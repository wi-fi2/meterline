"""A seeded, OpenAI-compatible mock provider with fault injection, for load tests and CI.

Replies come from OpenAssistant oasst1 (the reply paired with the prompt, if the prompt is in the
dataset), streamed at token boundaries and cut at max_tokens. Usage is counted with the same
tokenizer the gateway estimates with, so prompt estimates match reported usage exactly here; the
live smoke test is where the two differ.

Faults, each drawn per call from a generator seeded by (seed, request, how many times this request
was seen): 429 and 500 before the stream starts, an upstream connection drop part-way through the
stream, and slow streams. Every call is logged, so a load test can compare what the provider
"billed" with what the gateway charged.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import random
import time
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse
from starlette.routing import Route

from .tokens import count_messages, split_tokens

WORDS = "the of and to in is that for it as with was on be by this are or from at an have not which but".split()


@dataclass
class Faults:
    p429: float = 0.0
    p500: float = 0.0
    p_disconnect: float = 0.0   # upstream drops the connection mid-stream
    p_slow: float = 0.0
    ttft_ms: float = 80.0
    chunk_ms: float = 12.0
    chunk_tokens: int = 3
    slow_factor: float = 8.0


def load_replies(path: str | Path | None) -> dict[str, str]:
    if not path or not Path(path).exists():
        return {}
    rows = [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]
    return {r["prompt"]: r["reply"] for r in rows}


def create_mock(seed: int = 0, faults: Faults | None = None, dataset: str | Path | None = None) -> Starlette:
    faults = faults or Faults()
    replies = load_replies(dataset)
    seen: Counter[str] = Counter()
    calls: list[dict] = []

    async def completions(request: Request):
        body = await request.json()
        messages, model = body["messages"], body.get("model", "mock")
        key = hashlib.sha256(json.dumps([model, messages], sort_keys=True).encode()).hexdigest()
        seen[key] += 1
        rng = random.Random(f"{seed}:{key}:{seen[key]}")
        roll, cut_roll, slow_roll = rng.random(), rng.random(), rng.random()
        prompt_tokens = count_messages(messages)
        call = {"model": model, "prompt_tokens": prompt_tokens, "completion_tokens": 0, "status": "started", "t": time.time()}
        calls.append(call)
        if roll < faults.p429:
            call["status"] = "429"
            return JSONResponse({"error": {"message": "rate limited (injected)", "type": "rate_limit"}}, 429)
        if roll < faults.p429 + faults.p500:
            call["status"] = "500"
            return JSONResponse({"error": {"message": "internal error (injected)", "type": "server_error"}}, 500)

        last_user = next((m.get("content") for m in reversed(messages) if m.get("role") == "user"), "") or ""
        reply = replies.get(last_user) or " ".join(rng.choice(WORDS) for _ in range(rng.randint(20, 400)))
        pieces, budget, finish = [], int(body.get("max_tokens") or body.get("max_completion_tokens") or 4096), "stop"
        for text, n in split_tokens(reply):
            if budget - n < 0:
                finish = "length"
                break
            pieces.append((text, n))
            budget -= n
        cut_at = rng.randint(1, len(pieces) - 1) if cut_roll < faults.p_disconnect and len(pieces) > 1 else None
        delay = faults.chunk_ms * (faults.slow_factor if slow_roll < faults.p_slow else 1) / 1000
        include_usage = bool((body.get("stream_options") or {}).get("include_usage"))
        cid = f"chatcmpl-mock-{key[:8]}-{seen[key]}"

        def chunk(delta: dict, finish_reason=None, usage=None) -> str:
            payload = {"id": cid, "object": "chat.completion.chunk", "created": int(time.time()), "model": model,
                       "choices": [] if usage else [{"index": 0, "delta": delta, "finish_reason": finish_reason}]}
            if usage:
                payload["usage"] = usage
            return f"data: {json.dumps(payload)}\n\n"

        def usage() -> dict:
            c = call["completion_tokens"]
            return {"prompt_tokens": prompt_tokens, "completion_tokens": c, "total_tokens": prompt_tokens + c}

        if not body.get("stream"):
            await asyncio.sleep(faults.ttft_ms / 1000 + delay * len(pieces) / faults.chunk_tokens)
            call["completion_tokens"], call["status"] = sum(n for _, n in pieces), "completed"
            return JSONResponse({"id": cid, "object": "chat.completion", "created": int(time.time()), "model": model,
                                 "choices": [{"index": 0, "message": {"role": "assistant", "content": "".join(t for t, _ in pieces)},
                                              "finish_reason": finish}], "usage": usage()})

        async def stream():
            try:
                await asyncio.sleep(faults.ttft_ms / 1000)
                yield chunk({"role": "assistant", "content": ""})
                for i in range(0, len(pieces), faults.chunk_tokens):
                    if cut_at is not None and i >= cut_at:
                        call["status"] = "upstream_disconnect"
                        raise ConnectionAbortedError("injected upstream disconnect")
                    group = pieces[i:i + faults.chunk_tokens]
                    call["completion_tokens"] += sum(n for _, n in group)
                    yield chunk({"content": "".join(t for t, _ in group)})
                    await asyncio.sleep(delay)
                yield chunk({}, finish)
                if include_usage:
                    yield chunk({}, usage=usage())
                yield "data: [DONE]\n\n"
                call["status"] = "completed"
            finally:
                if call["status"] == "started":
                    call["status"] = "client_closed"

        return StreamingResponse(stream(), media_type="text/event-stream")

    async def get_calls(request: Request):
        return JSONResponse(calls)

    async def reset(request: Request):
        calls.clear()
        seen.clear()
        return JSONResponse({"ok": True})

    return Starlette(routes=[Route("/v1/chat/completions", completions, methods=["POST"]),
                             Route("/mock/calls", get_calls), Route("/mock/reset", reset, methods=["POST"])])
