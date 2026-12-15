"""The OpenAI-compatible gateway: POST /v1/chat/completions, streaming or not.

One request's life in the default `reserve` mode:

1. Estimate prompt tokens locally and price the worst case: the prompt bound (plus the largest
   calibrated per-deployment prompt overhead) and max_tokens of output, at the model's sell price.
   Reserve that amount (one Lua script). Not enough balance: 402.
2. Open the upstream stream, falling back across deployments on 429/5xx before the first token.
   No deployment answers: release the hold, return the error.
3. Relay the stream. When it ends, settle (one Lua script) at the provider-reported usage:
   - completed: charge the reported usage;
   - client went away mid-stream: charge the prompt and the tokens already delivered;
   - upstream failed mid-stream or the request ran past its deadline: charge nothing.
   Settling runs shielded from cancellation, so a disconnect cannot skip it.

`naive` mode is check-then-charge, for comparison; `off` does no metering at all.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import os
import time
import uuid

import anyio
import redis.asyncio as aioredis
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

from .config import Config
from .ledger import Ledger, TopupConflict, drain_forever, drain_outbox
from .prices import Model
from .reserve import NaiveWallet, Wallet, connect
from .tokens import count_messages, count_text
from .upstream import Breaker, Cache, Stream, UpstreamError, classify, open_stream

log = logging.getLogger("meterline")
PASSTHROUGH = ("temperature", "top_p", "stop", "seed", "presence_penalty", "frequency_penalty")


def error(status: int, kind: str, message: str, **extra) -> JSONResponse:
    return JSONResponse({"error": {"type": kind, "message": message, **extra}}, status)


def positive_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool) and v > 0


def invalid_customer(customer: str | None) -> str | None:
    """Redis keys put the customer id inside a {hash tag}, so a brace in it could make two customers' keys collide."""
    if customer is not None and (not customer or len(customer) > 200 or "{" in customer or "}" in customer
                                 or not customer.isprintable()):
        return "customer ids are 1 to 200 printable characters without { or }"
    return None


def invalid_request(body) -> str | None:
    """Why a chat request is malformed, checked before anything is held; None if it is fine."""
    if not isinstance(body, dict) or not isinstance(body.get("messages"), list) or not body["messages"] \
            or not all(isinstance(m, dict) for m in body["messages"]):
        return "body must be JSON with a non-empty messages list"
    for limit in ("max_tokens", "max_completion_tokens"):
        if body.get(limit) is not None and not positive_int(body[limit]):
            return f"{limit} must be a positive integer"
    return None


def body_hash(body: dict) -> str:
    """Identifies a request for its Idempotency-Key. Streaming is left out: a stored response replays either way."""
    same = {k: v for k, v in body.items() if k not in ("stream", "stream_options")}
    return hashlib.sha256(json.dumps(same, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


class Call:
    """One attempt at one request: what was asked, what came back, and how it was settled."""

    def __init__(self, cfg: Config, model: Model, body: dict, headers):
        self.cfg, self.model = cfg, model
        self.messages = body["messages"]
        self.max_tokens = min(body.get("max_tokens") or body.get("max_completion_tokens") or model.default_max_tokens,
                              model.max_output)  # invalid_request has checked both are positive integers when present
        self.params = {"max_tokens": self.max_tokens, **{k: body[k] for k in PASSTHROUGH if k in body}}
        self.customer = headers.get("x-customer-id")
        self.agent, self.tool = headers.get("x-agent-id"), headers.get("x-tool")
        self.idem = headers.get("idempotency-key")
        self.body_hash = body_hash(body) if self.idem else ""
        self.attempt = uuid.uuid4().hex
        self.est_prompt = self.hold = 0
        self.stream: Stream | None = None
        self.parts: list[str] = []
        self.usage: tuple[int, int] | None = None
        self.finish = None
        self.status = "failed"
        self.err: UpstreamError | None = None
        self.settled: dict = {}
        self.ended = False
        self.timing: dict[str, float] = {}  # time spent metering, reported back in the response
        self.started = time.monotonic()

    def tokens(self) -> tuple[int, int, str]:
        if self.usage:
            return self.usage[0], self.usage[1], "reported"
        return self.est_prompt, count_text("".join(self.parts)), "estimate"

    def record(self) -> dict:
        p, c, source = self.tokens() if self.stream else (0, 0, "none")
        dep = self.stream.deployment if self.stream else None
        return {"attempt_id": self.attempt, "customer_id": self.customer, "agent_id": self.agent, "tool": self.tool,
                "idempotency_key": self.idem, "model": self.model.name, "deployment": dep.name if dep else None,
                "status": self.status, "prompt_tokens": p, "completion_tokens": c, "est_prompt_tokens": self.est_prompt,
                "usage_source": source, "cost_paise": dep.cost(p, c) if dep else 0}

    def price(self) -> int:
        """What the customer owes for this attempt, by outcome (see the module docstring)."""
        if self.status == "failed" or self.stream is None:
            return 0
        p, c, _ = self.tokens()
        return self.model.price(p, c)

    def response(self) -> dict:
        p, c, _ = self.tokens()
        return {"id": f"chatcmpl-{self.attempt}", "object": "chat.completion", "created": int(time.time()), "model": self.model.name,
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "".join(self.parts)},
                             "finish_reason": self.finish or "stop"}],
                "usage": {"prompt_tokens": p, "completion_tokens": c, "total_tokens": p + c},
                "meterline": self.settled}


class Metering:
    """Mode-specific money handling: `begin` before the upstream call, `end` after it."""

    def __init__(self, cfg: Config, r: aioredis.Redis | None):
        self.cfg = cfg
        self.wallet = Wallet(r, cfg.prefix, cfg.hold_ttl_s, cfg.idempotency_ttl_s) if r is not None else None
        self.naive = NaiveWallet(r, cfg.prefix) if r is not None else None

    async def begin(self, call: Call):
        """Returns a response to send instead of calling upstream, or None to go ahead."""
        if self.cfg.mode == "off":
            return None
        if not call.customer:
            return error(400, "missing_customer", "send the customer id in the X-Customer-Id header")
        if why := invalid_customer(call.customer):
            return error(400, "invalid_customer", why)
        t0 = time.perf_counter()
        call.est_prompt = count_messages(call.messages)
        call.hold = call.model.hold(call.est_prompt, call.max_tokens, self.cfg.prompt_margin, self.cfg.prompt_pad)
        t1 = time.perf_counter()
        call.timing["estimate_ms"] = round(1000 * (t1 - t0), 3)
        if self.cfg.mode == "naive":
            available = await self.naive.available(call.customer)
            call.timing["check_ms"] = round(1000 * (time.perf_counter() - t1), 3)
            if available < call.hold:
                return error(402, "insufficient_balance", "balance too low for this request", available_paise=available,
                             required_paise=call.hold)
            return None
        res = await self.wallet.reserve(call.customer, call.attempt, call.hold, call.idem, call.body_hash)
        call.timing["reserve_ms"] = round(1000 * (time.perf_counter() - t1), 3)
        if res.status == "insufficient":
            return error(402, "insufficient_balance", "balance too low for this request's worst-case price",
                         available_paise=res.balance, required_paise=call.hold)
        if res.status == "mismatch":
            return error(422, "idempotency_key_reused", "this Idempotency-Key was used with a different request body")
        if res.status == "inflight":
            return error(409, "idempotency_conflict", "a request with this Idempotency-Key is still in progress")
        if res.status == "done":
            return res.response
        return None

    async def end(self, call: Call) -> None:
        if self.cfg.mode == "off" or call.ended:
            return
        call.ended = True
        t0 = time.perf_counter()
        price, rec = call.price(), call.record()
        if self.cfg.mode == "naive":
            if price:
                after = await self.naive.charge(call.customer, price, rec)
                call.timing["charge_ms"] = round(1000 * (time.perf_counter() - t0), 3)
                call.settled = {"charged_paise": price, "balance_paise": after, "timing_ms": call.timing}
            return
        s = await self.wallet.settle(call.customer, call.attempt, price, rec, call.idem,
                                     call.response() if call.status == "completed" else None)
        call.timing["settle_ms"] = round(1000 * (time.perf_counter() - t0), 3)
        if s.status != "ok":
            log.error("settle found no hold for attempt %s (swept?); %d paise not charged", call.attempt, price)
        call.settled = {"charged_paise": s.charged, "uncollected_paise": s.uncollected, "balance_paise": s.balance,
                        "timing_ms": call.timing}
        if call.stream and call.stream.attempts:
            call.settled["failed_attempts"] = call.stream.attempts


async def relay(call: Call, metering: Metering):
    """Yield text deltas from upstream; settle exactly once when the stream ends however it ends."""
    call.status = "aborted"
    try:
        async for ev in call.stream:
            if ev[0] == "delta":
                call.parts.append(ev[1])
                yield ev[1]
            elif ev[0] == "usage":
                call.usage = (ev[1], ev[2])
            elif ev[0] == "finish":
                call.finish = ev[1]
            if time.monotonic() - call.started > call.cfg.request_timeout_s:
                raise UpstreamError("request deadline exceeded", 504, False, mid_stream=True)
        call.status = "completed"
    except Exception as exc:  # noqa: BLE001 - upstream failure mid-stream; the client is told below
        call.status, call.err = "failed", classify(exc)
    finally:
        with anyio.CancelScope(shield=True):
            await call.stream.aclose()
            await metering.end(call)


def sse(obj) -> str:
    return f"data: {json.dumps(obj)}\n\n"


def chunk(call_id: str, model: str, delta: dict, finish=None) -> dict:
    return {"id": call_id, "object": "chat.completion.chunk", "created": int(time.time()), "model": model,
            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}


class MeteredStream(StreamingResponse):
    """Closes the body and settles even when the client vanished before or during streaming.

    Starlette stops iterating a body when the client disconnects but does not close it; an
    unclosed generator would leave the hold open until the sweeper finds it.
    """

    def __init__(self, call: Call, metering: Metering, headers: dict):
        super().__init__(sse_stream(call, metering), media_type="text/event-stream", headers=headers)
        self.call, self.metering = call, metering

    async def __call__(self, scope, receive, send):
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                await self.body_iterator.aclose()
                if not self.call.ended:  # never started streaming
                    self.call.status = "aborted"
                    await self.call.stream.aclose()
                    await self.metering.end(self.call)


async def sse_stream(call: Call, metering: Metering):
    cid = f"chatcmpl-{call.attempt}"
    yield sse(chunk(cid, call.model.name, {"role": "assistant", "content": ""}))
    async with contextlib.aclosing(relay(call, metering)) as texts:
        async for text in texts:
            yield sse(chunk(cid, call.model.name, {"content": text}))
    if call.status == "completed":
        yield sse(chunk(cid, call.model.name, {}, call.finish or "stop"))
        resp = call.response()
        yield sse({"id": cid, "object": "chat.completion.chunk", "created": resp["created"], "model": call.model.name,
                   "choices": [], "usage": resp["usage"], "meterline": call.settled})
    else:
        yield sse({"error": {"type": "upstream_error", "message": str(call.err), "meterline": call.settled}})
    yield "data: [DONE]\n\n"


def replay(stored: str, stream: bool):
    """A completed response for a repeated Idempotency-Key: sent again, never charged again."""
    resp = json.loads(stored)
    headers = {"X-Meterline-Replayed": "true"}
    if not stream:
        return JSONResponse(resp, headers=headers)
    choice = resp["choices"][0]

    async def gen():
        yield sse(chunk(resp["id"], resp["model"], {"role": "assistant", "content": choice["message"]["content"]}))
        yield sse(chunk(resp["id"], resp["model"], {}, choice["finish_reason"]))
        yield sse({"id": resp["id"], "object": "chat.completion.chunk", "created": resp["created"], "model": resp["model"],
                   "choices": [], "usage": resp["usage"], "meterline": resp.get("meterline", {})})
        yield "data: [DONE]\n\n"
    return StreamingResponse(gen(), media_type="text/event-stream", headers=headers)


def create_app(cfg: Config) -> FastAPI:
    breakers: dict[str, Breaker] = {}
    cache = Cache(cfg.cache_dir, cfg.cache_only) if cfg.cache_dir else None
    state: dict = {}

    async def sweep_forever():
        while True:
            await asyncio.sleep(min(30, cfg.hold_ttl_s / 4))
            with contextlib.suppress(Exception):
                if n := await state["metering"].wallet.sweep():
                    log.warning("released %d expired holds", n)

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        tasks = []
        r = None
        if cfg.mode != "off":
            r = connect(cfg.redis_url)
            state["redis"] = r
            # Two connections: one for the outbox drainer, one for the HTTP handlers (top-ups).
            state["drain_ledger"] = await Ledger.connect(cfg.database_url)
            await state["drain_ledger"].migrate()
            state["ledger"] = await Ledger.connect(cfg.database_url)
        state["metering"] = Metering(cfg, r)
        if r is not None:
            k = state["metering"].wallet.k
            await drain_outbox(r, k, state["drain_ledger"], batch=0)  # records a crashed gateway left in processing
            tasks = [asyncio.create_task(drain_forever(r, k, state["drain_ledger"])), asyncio.create_task(sweep_forever())]
        yield
        for t in tasks:
            t.cancel()
        if r is not None:
            await asyncio.gather(*tasks, return_exceptions=True)
            await drain_outbox(r, state["metering"].wallet.k, state["drain_ledger"], batch=100_000)
            await state["drain_ledger"].close()
            await state["ledger"].close()
            await r.aclose()

    app = FastAPI(title="meterline", lifespan=lifespan)

    def admin_ok(request: Request) -> bool:
        token = os.environ.get("METERLINE_ADMIN_TOKEN")
        return not token or request.headers.get("authorization") == f"Bearer {token}"

    @app.post("/v1/chat/completions")
    async def completions(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = None
        if why := invalid_request(body):
            return error(400, "invalid_request", why)
        model = cfg.models.get(body.get("model"))
        if model is None:
            return error(404, "model_not_found", f"unknown model {body.get('model')!r}; known: {sorted(cfg.models)}")
        call, metering = Call(cfg, model, body, request.headers), state["metering"]
        stream = bool(body.get("stream"))
        early = await metering.begin(call)
        if isinstance(early, str):
            return replay(early, stream)
        if early is not None:
            return early
        try:
            call.stream = await open_stream(model, call.messages, call.params, breakers, cache, timeout=cfg.request_timeout_s)
        except Exception as exc:  # noqa: BLE001 - nothing reached the client; release and report
            call.err = classify(exc)
            with anyio.CancelScope(shield=True):
                await metering.end(call)
            status = call.err.status if call.err.status < 500 or call.err.status == 504 else 502
            return error(status, "upstream_error", str(call.err), meterline=call.settled)
        headers = {"X-Meterline-Deployment": call.stream.deployment.name, "X-Meterline-Hold-Paise": str(call.hold)}
        if stream:
            return MeteredStream(call, metering, headers)
        async for _ in relay(call, metering):
            pass
        if call.status != "completed":
            return error(502, "upstream_error", str(call.err), meterline=call.settled)
        return JSONResponse(call.response(), headers=headers)

    @app.get("/v1/wallets/{customer}")
    async def wallet(customer: str):
        if cfg.mode == "off":
            return error(404, "metering_off", "metering is off")
        return await state["metering"].wallet.balance(customer)

    @app.post("/v1/wallets/{customer}/topups")
    async def topup(customer: str, request: Request):
        if not admin_ok(request):
            return error(401, "unauthorized", "admin token required")
        if why := invalid_customer(customer):
            return error(400, "invalid_customer", why)
        try:
            body = await request.json()
        except ValueError:
            body = None
        if not isinstance(body, dict) or not positive_int(body.get("amount_paise")):
            return error(400, "invalid_request", "amount_paise must be a positive integer")
        topup_id = body.get("topup_id") or uuid.uuid4().hex
        if not isinstance(topup_id, str) or len(topup_id) > 200:
            return error(400, "invalid_request", "topup_id must be a string of at most 200 characters")
        amount = body["amount_paise"]
        try:
            # System of record first. A retried id must carry the amount the ledger recorded for it.
            await state["ledger"].topup(customer, topup_id, amount)
        except TopupConflict as exc:
            return error(409, "topup_conflict", str(exc), recorded_paise=exc.recorded, requested_paise=exc.requested)
        status, balance = await state["metering"].wallet.topup(customer, topup_id, amount)  # ... then the hot path
        return {"topup_id": topup_id, "status": status, "available_paise": balance}

    @app.get("/healthz")
    async def health():
        return {"ok": True, "mode": cfg.mode, "breakers": {k: b.state for k, b in breakers.items()}}

    return app
