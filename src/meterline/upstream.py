"""Calling the model: LiteLLM as a library, fallback across deployments, a circuit breaker per
deployment, and an optional on-disk response cache.

A stream is turned into three kinds of event: ("delta", text), ("usage", prompt_tokens,
completion_tokens) and ("finish", reason). Fallback happens only before the first event reaches
the gateway: once text has gone to the client a second provider cannot continue it.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path

import litellm

from .prices import Deployment, Model

RETRYABLE = {408, 409, 429, 500, 502, 503, 504, 529}


class UpstreamError(Exception):
    def __init__(self, message: str, status: int = 502, retryable: bool = True, mid_stream: bool = False):
        super().__init__(message)
        self.status, self.retryable, self.mid_stream = status, retryable, mid_stream


def classify(exc: BaseException) -> UpstreamError:
    if isinstance(exc, UpstreamError):
        return exc
    status = getattr(exc, "status_code", None)
    if isinstance(exc, (litellm.Timeout, litellm.APIConnectionError)) or status is None:
        return UpstreamError(f"{type(exc).__name__}: {exc}", 502, True)
    return UpstreamError(f"{type(exc).__name__}: {exc}", int(status), int(status) in RETRYABLE)


class Breaker:
    """Opens after `failures` consecutive retryable failures; after `cooldown` lets one trial through."""

    def __init__(self, failures: int = 3, cooldown: float = 10.0, clock=time.monotonic):
        self.failures, self.cooldown, self.clock = failures, cooldown, clock
        self.count, self.opened_at, self.trial = 0, None, False

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        return "half-open" if self.clock() - self.opened_at >= self.cooldown else "open"

    def allow(self) -> bool:
        state = self.state
        if state == "closed":
            return True
        if state == "half-open" and not self.trial:
            self.trial = True
            return True
        return False

    def success(self) -> None:
        self.count, self.opened_at, self.trial = 0, None, False

    def failure(self) -> None:
        self.count += 1
        if self.trial or self.count >= self.failures:
            self.opened_at, self.trial = self.clock(), False


@dataclass
class Stream:
    deployment: Deployment
    events: AsyncIterator[tuple]
    first: tuple
    attempts: list[dict] = field(default_factory=list)
    _close: object = None

    async def __aiter__(self):
        yield self.first
        async for ev in self.events:
            yield ev

    async def aclose(self) -> None:
        if self._close is not None:
            try:
                await self._close()
            except Exception:  # noqa: BLE001 - closing a broken stream must not mask the real error
                pass


class Cache:
    """Upstream events on disk, keyed by a hash of the request. Recorded once, replayed after."""

    def __init__(self, directory: str | Path, only: bool = False):
        self.dir, self.only = Path(directory), only
        self.dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def key(dep: Deployment, messages: list[dict], params: dict) -> str:
        blob = json.dumps({"model": dep.litellm_model, "messages": messages, "params": params}, sort_keys=True)
        return hashlib.sha256(blob.encode()).hexdigest()[:24]

    def get(self, key: str) -> list[tuple] | None:
        p = self.dir / f"{key}.json"
        return [tuple(e) for e in json.loads(p.read_text())["events"]] if p.exists() else None

    def put(self, key: str, dep: Deployment, events: list[tuple]) -> None:
        tmp = self.dir / f"{key}.json.tmp"
        tmp.write_text(json.dumps({"deployment": dep.name, "model": dep.litellm_model, "events": events}))
        tmp.replace(self.dir / f"{key}.json")


async def _litellm_events(resp) -> AsyncIterator[tuple]:
    async for chunk in resp:
        for choice in getattr(chunk, "choices", None) or []:
            text = getattr(choice.delta, "content", None)
            if text:
                yield ("delta", text)
            if choice.finish_reason:
                yield ("finish", choice.finish_reason)
        usage = getattr(chunk, "usage", None)
        if usage and getattr(usage, "prompt_tokens", None) is not None:
            yield ("usage", int(usage.prompt_tokens), int(usage.completion_tokens or 0))


async def _replay(events: list[tuple]) -> AsyncIterator[tuple]:
    for ev in events:
        yield ev


async def _recording(it: AsyncIterator[tuple], cache: Cache, key: str, dep: Deployment) -> AsyncIterator[tuple]:
    seen = []
    async for ev in it:
        seen.append(list(ev))
        yield ev
    if any(e[0] == "usage" for e in seen):  # only complete responses are worth replaying
        cache.put(key, dep, seen)


async def open_stream(model: Model, messages: list[dict], params: dict, breakers: dict[str, Breaker],
                      cache: Cache | None = None, timeout: float = 300.0) -> Stream:
    """Start a streamed completion on the first deployment that answers, in the model's order."""
    attempts, last = [], None
    for dep in model.deployments:
        breaker = breakers.setdefault(dep.name, Breaker())
        if not breaker.allow():
            attempts.append({"deployment": dep.name, "error": "circuit open"})
            continue
        key = Cache.key(dep, messages, params) if cache else None
        cached = cache.get(key) if cache else None
        if cached is not None:
            it, close = _replay(cached), None
        elif cache is not None and cache.only:
            last = UpstreamError(f"no cached response for {dep.name} and cache_only is set", 502, True)
            attempts.append({"deployment": dep.name, "error": str(last)})
            continue
        else:
            it, close = None, None
        try:
            if it is None:
                resp = await litellm.acompletion(
                    model=dep.litellm_model, messages=messages, stream=True, stream_options={"include_usage": True},
                    api_base=dep.api_base, api_key=os.environ.get(dep.api_key_env) if dep.api_key_env else "none",
                    num_retries=0, timeout=timeout, **params)
                it = _litellm_events(resp)
                close = getattr(resp, "aclose", None)
                if cache is not None:
                    it = _recording(it, cache, key, dep)
            first = await anext(it)
        except StopAsyncIteration:
            first = ("finish", "stop")
        except Exception as exc:  # noqa: BLE001 - every provider error is classified, not swallowed
            last = classify(exc)
            attempts.append({"deployment": dep.name, "error": str(last)[:200], "status": last.status})
            if not last.retryable:
                breaker.success()  # the provider answered; the request was the problem
                raise last from exc
            breaker.failure()
            continue
        breaker.success()
        return Stream(dep, it, first, attempts, close)
    raise last or UpstreamError("no deployment available (all circuits open)", 503, True)
