"""The hot-path wallet in Redis: atomic reserve, settle and release, each one Lua script.

Per customer, Redis holds the *available* balance (paise not yet promised to any request) and a hash
of open holds. A request reserves its worst-case price before the upstream call; that check and the
decrement are one script, so no interleaving of concurrent requests can promise the same paisa
twice. When the call ends it settles: the actual price comes out of the hold and the remainder goes
back. Each settle also appends a usage record to an outbox list in the same script, so a charge
cannot happen in Redis without a record for Postgres, the system of record (see `ledger.py`).

`NaiveWallet` is the check-then-charge design kept for comparison: read the balance, call the
model, subtract afterwards.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass

import redis.asyncio as aioredis

# Every script refuses an amount that is not a non-negative integer (a top-up: a positive one), so
# a bad caller cannot turn a hold or a charge into a credit.
# KEYS: avail, holds, idem, deadlines  ARGV: attempt, amount, now, hold_ttl, use_idem, idem_ttl, member, body_hash
RESERVE = """
local amount = tonumber(ARGV[2])
if not amount or amount < 0 or amount ~= math.floor(amount) then return {'invalid', 0, ''} end
if ARGV[5] == '1' then
  local state, body = unpack(redis.call('HMGET', KEYS[3], 'state', 'body'))
  if state and body ~= ARGV[8] then return {'mismatch', 0, ''} end
  if state == 'inflight' then return {'inflight', 0, ''} end
  if state == 'done' then return {'done', 0, redis.call('HGET', KEYS[3], 'response')} end
end
local avail = tonumber(redis.call('GET', KEYS[1]) or '0')
if avail < amount then return {'insufficient', avail, ''} end
redis.call('DECRBY', KEYS[1], amount)
redis.call('HSET', KEYS[2], ARGV[1], amount)
redis.call('ZADD', KEYS[4], tonumber(ARGV[3]) + tonumber(ARGV[4]), ARGV[7])
if ARGV[5] == '1' then
  redis.call('HSET', KEYS[3], 'state', 'inflight', 'attempt', ARGV[1], 'body', ARGV[8])
  redis.call('EXPIRE', KEYS[3], tonumber(ARGV[6]))
end
return {'ok', avail - amount, ''}
"""

# KEYS: avail, holds, idem, deadlines, outbox
# ARGV: attempt, price, record_json, response_json, use_idem, keep_response, idem_ttl, member
# The price may exceed the hold when the provider reports more prompt tokens than the bound we
# reserved for. The excess is taken from the available balance only as far as it reaches; the rest
# is recorded as uncollected. The balance never goes below zero.
SETTLE = """
local price = tonumber(ARGV[2])
if not price or price < 0 or price ~= math.floor(price) then return {'invalid', 0, 0, 0} end
local held = redis.call('HGET', KEYS[2], ARGV[1])
if not held then return {'unknown', 0, 0, 0} end
held = tonumber(held)
local charged, uncollected = price, 0
if price <= held then
  redis.call('INCRBY', KEYS[1], held - price)
else
  local avail = tonumber(redis.call('GET', KEYS[1]) or '0')
  local take = math.min(price - held, math.max(avail, 0))
  redis.call('DECRBY', KEYS[1], take)
  charged = held + take
  uncollected = price - charged
end
redis.call('HDEL', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[8])
local after = tonumber(redis.call('GET', KEYS[1]) or '0')
local rec = cjson.decode(ARGV[3])
rec['held_paise'] = held
rec['charged_paise'] = charged
rec['uncollected_paise'] = uncollected
rec['avail_after'] = after
redis.call('RPUSH', KEYS[5], cjson.encode(rec))
if ARGV[5] == '1' and redis.call('HGET', KEYS[3], 'attempt') == ARGV[1] then
  if ARGV[6] == '1' then
    redis.call('HSET', KEYS[3], 'state', 'done', 'response', ARGV[4])
    redis.call('EXPIRE', KEYS[3], tonumber(ARGV[7]))
  else
    redis.call('DEL', KEYS[3])
  end
end
return {'ok', charged, uncollected, after}
"""

# KEYS: avail, topups  ARGV: topup_id, amount
TOPUP = """
local amount = tonumber(ARGV[2])
if not amount or amount <= 0 or amount ~= math.floor(amount) then return {'invalid', 0} end
if redis.call('SADD', KEYS[2], ARGV[1]) == 0 then return {'duplicate', tonumber(redis.call('GET', KEYS[1]) or '0')} end
return {'ok', redis.call('INCRBY', KEYS[1], amount)}
"""


@dataclass
class Reservation:
    status: str            # ok | insufficient | inflight | done | mismatch (key reused with a different body)
    balance: int = 0       # available balance after the hold (ok) or as found (insufficient)
    response: str = ""     # the stored response when status is done


@dataclass
class Settlement:
    status: str            # ok | unknown (hold already settled, released or swept)
    charged: int = 0
    uncollected: int = 0
    balance: int = 0


def _member(customer: str, attempt: str, idem_key: str | None) -> str:
    """A hold's entry in the deadline set: enough to release it, idempotency key included."""
    return json.dumps([customer, attempt, idem_key])


def _s(v) -> str:
    return v.decode() if isinstance(v, bytes) else str(v)


def connect(url: str, max_connections: int = 64) -> aioredis.Redis:
    """A client whose pool makes callers wait for a free connection instead of failing at the cap."""
    return aioredis.Redis(connection_pool=aioredis.BlockingConnectionPool.from_url(url, max_connections=max_connections, timeout=30))


class Keys:
    def __init__(self, prefix: str):
        self.p = prefix
        self.deadlines = f"{prefix}deadlines"
        self.outbox = f"{prefix}outbox"
        self.processing = f"{prefix}outbox:processing"

    # The {customer} hash tag keeps one customer's keys in one cluster slot.
    def avail(self, c: str) -> str:
        return f"{self.p}avail:{{{c}}}"

    def holds(self, c: str) -> str:
        return f"{self.p}holds:{{{c}}}"

    def topups(self, c: str) -> str:
        return f"{self.p}topups:{{{c}}}"

    def idem(self, c: str, key: str | None) -> str:
        return f"{self.p}idem:{{{c}}}:{key or '-'}"


class Wallet:
    """Reserve-and-settle wallet. Every method is one round trip and one atomic script."""

    def __init__(self, r: aioredis.Redis, prefix: str = "ml:", hold_ttl_s: int = 600, idempotency_ttl_s: int = 86_400):
        self.r, self.k = r, Keys(prefix)
        self.hold_ttl_s, self.idem_ttl_s = hold_ttl_s, idempotency_ttl_s
        self._reserve = r.register_script(RESERVE)
        self._settle = r.register_script(SETTLE)
        self._topup = r.register_script(TOPUP)

    async def reserve(self, customer: str, attempt: str, amount: int, idem_key: str | None = None,
                      body_hash: str = "") -> Reservation:
        """Hold `amount`. With an idempotency key, `body_hash` identifies the request: a later request
        with the same key and a different hash gets status `mismatch` and nothing is held."""
        k = self.k
        status, balance, response = await self._reserve(
            keys=[k.avail(customer), k.holds(customer), k.idem(customer, idem_key), k.deadlines],
            args=[attempt, amount, int(time.time()), self.hold_ttl_s, int(bool(idem_key)), self.idem_ttl_s,
                  _member(customer, attempt, idem_key), body_hash])
        if _s(status) == "invalid":
            raise ValueError(f"hold must be a non-negative integer number of paise, got {amount!r}")
        return Reservation(_s(status), int(balance), _s(response))

    async def settle(self, customer: str, attempt: str, price: int, record: dict, idem_key: str | None = None,
                     response: dict | None = None) -> Settlement:
        """Charge `price` against the attempt's hold and return the rest. Settling twice is a no-op.

        With `response`, an idempotency key's later retries get that response back; without, the
        key is freed so a retry runs again (used when the attempt failed or was cut off).
        """
        k = self.k
        status, charged, uncollected, balance = await self._settle(
            keys=[k.avail(customer), k.holds(customer), k.idem(customer, idem_key), k.deadlines, k.outbox],
            args=[attempt, price, json.dumps(record), json.dumps(response) if response is not None else "",
                  int(bool(idem_key)), int(response is not None), self.idem_ttl_s, _member(customer, attempt, idem_key)])
        if _s(status) == "invalid":
            raise ValueError(f"price must be a non-negative integer number of paise, got {price!r}")
        return Settlement(_s(status), int(charged), int(uncollected), int(balance))

    async def release(self, customer: str, attempt: str, record: dict, idem_key: str | None = None) -> Settlement:
        return await self.settle(customer, attempt, 0, record, idem_key)

    async def topup(self, customer: str, topup_id: str, amount: int) -> tuple[str, int]:
        status, balance = await self._topup(keys=[self.k.avail(customer), self.k.topups(customer)], args=[topup_id, amount])
        if _s(status) == "invalid":
            raise ValueError(f"top-up must be a positive integer number of paise, got {amount!r}")
        return _s(status), int(balance)

    async def balance(self, customer: str) -> dict:
        avail = int(await self.r.get(self.k.avail(customer)) or 0)
        holds = {_s(a): int(v) for a, v in (await self.r.hgetall(self.k.holds(customer))).items()}
        return {"available_paise": avail, "held_paise": sum(holds.values()), "open_holds": len(holds)}

    async def sweep(self, now: float | None = None) -> int:
        """Release holds past their deadline: the backstop for a gateway that died mid-request."""
        expired = await self.r.zrangebyscore(self.k.deadlines, "-inf", int(now if now is not None else time.time()))
        n = 0
        for member in map(_s, expired):
            customer, attempt, idem_key = json.loads(member)
            s = await self.release(customer, attempt, {"attempt_id": attempt, "customer_id": customer, "status": "swept"}, idem_key)
            n += s.status == "ok"
        return n


class NaiveWallet:
    """Check-then-charge: the obvious design, and the one that overdraws under concurrency."""

    def __init__(self, r: aioredis.Redis, prefix: str = "ml:"):
        self.r, self.k = r, Keys(prefix)

    async def available(self, customer: str) -> int:
        return int(await self.r.get(self.k.avail(customer)) or 0)

    async def charge(self, customer: str, price: int, record: dict) -> int:
        after = await self.r.decrby(self.k.avail(customer), price)
        rec = dict(record, held_paise=0, charged_paise=price, uncollected_paise=0, avail_after=after)
        await self.r.rpush(self.k.outbox, json.dumps(rec))
        return after
