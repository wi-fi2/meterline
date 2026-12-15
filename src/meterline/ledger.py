"""The system of record: an append-only, double-entry ledger in Postgres, in integer paise.

Every money movement is a journal entry whose postings sum to zero (debits positive, credits
negative), checked by a deferred constraint trigger at commit. Rows are never updated or deleted;
triggers refuse it. Each entry carries a unique idempotency key, so writing the same usage record
twice (the outbox is at-least-once) changes nothing.

Accounts: `cash` (asset), `wallet:<customer>` (liability: prepaid money we hold for them),
`revenue`, `cogs` (what upstreams charge us) and `payable:<deployment>` (what we owe them).
A top-up debits cash and credits the wallet; a request debits the wallet and credits revenue, and
its upstream cost debits cogs and credits the deployment's payable.
"""

from __future__ import annotations

import asyncio
import json
import logging

import psycopg

log = logging.getLogger("meterline")

SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (
  id   bigserial PRIMARY KEY,
  name text NOT NULL UNIQUE,
  kind text NOT NULL CHECK (kind IN ('asset', 'liability', 'revenue', 'expense'))
);
CREATE TABLE IF NOT EXISTS journal (
  id              bigserial PRIMARY KEY,
  idempotency_key text NOT NULL UNIQUE,
  memo            text NOT NULL,
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS postings (
  journal_id bigint NOT NULL REFERENCES journal (id),
  account_id bigint NOT NULL REFERENCES accounts (id),
  amount     bigint NOT NULL CHECK (amount <> 0)
);
-- Balance of one account = sum over its postings. With amount in the index the sum is an
-- index-only scan over that account's rows instead of a scan of every posting.
CREATE INDEX IF NOT EXISTS postings_account ON postings (account_id) INCLUDE (amount);
-- Reports join a request's usage row to its postings through journal_id.
CREATE INDEX IF NOT EXISTS postings_journal ON postings (journal_id);
CREATE TABLE IF NOT EXISTS usage (
  attempt_id        text PRIMARY KEY,
  journal_id        bigint REFERENCES journal (id),
  customer_id       text NOT NULL,
  agent_id          text,
  tool              text,
  idempotency_key   text,
  model             text,
  deployment        text,
  status            text NOT NULL,
  prompt_tokens     int,
  completion_tokens int,
  est_prompt_tokens int,
  usage_source      text,
  held_paise        bigint NOT NULL DEFAULT 0,
  charged_paise     bigint NOT NULL DEFAULT 0,
  uncollected_paise bigint NOT NULL DEFAULT 0,
  cost_paise        bigint NOT NULL DEFAULT 0,
  avail_after       bigint,
  seq               bigserial,
  created_at        timestamptz NOT NULL DEFAULT now()
);
-- Invoices and margin reports read one customer's rows over a period.
CREATE INDEX IF NOT EXISTS usage_customer_time ON usage (customer_id, created_at);

CREATE OR REPLACE FUNCTION ml_balanced() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF (SELECT sum(amount) FROM postings WHERE journal_id = NEW.journal_id) <> 0 THEN
    RAISE EXCEPTION 'journal % does not balance', NEW.journal_id;
  END IF;
  RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION ml_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION '% is append-only', TG_TABLE_NAME;
END $$;
DO $$ BEGIN
  CREATE CONSTRAINT TRIGGER postings_balanced AFTER INSERT ON postings
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ml_balanced();
  CREATE TRIGGER journal_append_only BEFORE UPDATE OR DELETE ON journal FOR EACH ROW EXECUTE FUNCTION ml_append_only();
  CREATE TRIGGER postings_append_only BEFORE UPDATE OR DELETE ON postings FOR EACH ROW EXECUTE FUNCTION ml_append_only();
  CREATE TRIGGER usage_append_only BEFORE UPDATE OR DELETE ON usage FOR EACH ROW EXECUTE FUNCTION ml_append_only();
  CREATE TRIGGER journal_no_truncate BEFORE TRUNCATE ON journal EXECUTE FUNCTION ml_append_only();
  CREATE TRIGGER postings_no_truncate BEFORE TRUNCATE ON postings EXECUTE FUNCTION ml_append_only();
  CREATE TRIGGER usage_no_truncate BEFORE TRUNCATE ON usage EXECUTE FUNCTION ml_append_only();
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;
"""

class TopupConflict(ValueError):
    def __init__(self, topup_id: str, recorded: int | None, requested: int):
        super().__init__(f"top-up {topup_id!r} was already recorded with {recorded} paise, not {requested}")
        self.topup_id, self.recorded, self.requested = topup_id, recorded, requested


KINDS = {"cash": "asset", "revenue": "revenue", "cogs": "expense"}


def _kind(name: str) -> str:
    return KINDS.get(name) or {"wallet": "liability", "payable": "liability"}[name.split(":", 1)[0]]


class Ledger:
    """One Postgres connection.

    A psycopg connection runs one transaction at a time: a second `transaction()` opened by another
    task on the same connection nests as a savepoint inside the first and commits or rolls back
    with it. So every method takes the lock, and the gateway gives the outbox drainer and the HTTP
    handlers a Ledger (a connection) each, so a top-up never waits behind a drain.
    """

    def __init__(self, conn: psycopg.AsyncConnection):
        self.conn = conn
        self.lock = asyncio.Lock()
        self._accounts: dict[str, int] = {}

    @classmethod
    async def connect(cls, url: str) -> Ledger:
        return cls(await psycopg.AsyncConnection.connect(url, autocommit=True))

    async def close(self) -> None:
        await self.conn.close()

    async def migrate(self) -> None:
        await self.conn.execute(SCHEMA)

    async def _account(self, cur, name: str) -> int:
        if name not in self._accounts:
            await cur.execute("INSERT INTO accounts (name, kind) VALUES (%s, %s) ON CONFLICT (name) DO NOTHING", (name, _kind(name)))
            await cur.execute("SELECT id FROM accounts WHERE name = %s", (name,))
            self._accounts[name] = (await cur.fetchone())[0]
        return self._accounts[name]

    async def _entry(self, cur, key: str, memo: str, postings: list[tuple[str, int]]) -> int | None:
        """Insert one journal entry; None if the key was already written."""
        postings = [(a, amt) for a, amt in postings if amt]
        if not postings:
            return None
        await cur.execute("INSERT INTO journal (idempotency_key, memo) VALUES (%s, %s) "
                          "ON CONFLICT (idempotency_key) DO NOTHING RETURNING id", (key, memo))
        row = await cur.fetchone()
        if row is None:
            return None
        for account, amt in postings:
            await cur.execute("INSERT INTO postings (journal_id, account_id, amount) VALUES (%s, %s, %s)",
                              (row[0], await self._account(cur, account), amt))
        return row[0]

    async def topup(self, customer: str, topup_id: str, amount: int) -> bool:
        """Credit a wallet once per (customer, topup_id). True if written now, False if already written
        with the same amount; TopupConflict if that id was already written with a different amount."""
        if isinstance(amount, bool) or not isinstance(amount, int) or amount <= 0:
            raise ValueError("top-up must be a positive integer number of paise")
        # Top-up ids are the caller's, so they are unique per customer, not globally. JSON keeps the
        # pair unambiguous: customer "a:b" with id "c" is not customer "a" with id "b:c".
        key = "topup:" + json.dumps([customer, topup_id], separators=(",", ":"))
        try:
            async with self.lock, self.conn.transaction(), self.conn.cursor() as cur:
                if await self._entry(cur, key, f"top-up {customer}", [("cash", amount), (f"wallet:{customer}", -amount)]) is not None:
                    return True
                canonical = await self._topup_amount(cur, key)
            if canonical != amount:
                raise TopupConflict(topup_id, canonical, amount)
            return False
        except Exception:
            self._accounts.clear()  # an account created in a rolled-back transaction does not exist
            raise

    async def _topup_amount(self, cur, key: str) -> int | None:
        await cur.execute("SELECT p.amount FROM journal j JOIN postings p ON p.journal_id = j.id "
                          "JOIN accounts a ON a.id = p.account_id WHERE j.idempotency_key = %s AND a.name = 'cash'", (key,))
        row = await cur.fetchone()
        return None if row is None else int(row[0])

    async def record_usage(self, rec: dict) -> bool:
        """Write one settled request: its usage row and, if money moved, its journal entry.

        Idempotent on attempt_id. Returns False when the record was already written.
        """
        try:
            async with self.lock:
                return await self._record_usage(rec)
        except Exception:
            self._accounts.clear()
            raise

    async def _record_usage(self, rec: dict) -> bool:
        async with self.conn.transaction(), self.conn.cursor() as cur:
            await cur.execute("SELECT 1 FROM usage WHERE attempt_id = %s", (rec["attempt_id"],))
            if await cur.fetchone():
                return False
            charged, cost = int(rec.get("charged_paise", 0)), int(rec.get("cost_paise", 0))
            journal_id = await self._entry(cur, f"usage:{rec['attempt_id']}", f"{rec.get('status')} {rec.get('model')}", [
                (f"wallet:{rec['customer_id']}", charged), ("revenue", -charged),
                ("cogs", cost), (f"payable:{rec.get('deployment') or 'none'}", -cost)])
            cols = ["attempt_id", "customer_id", "agent_id", "tool", "idempotency_key", "model", "deployment", "status",
                    "prompt_tokens", "completion_tokens", "est_prompt_tokens", "usage_source", "held_paise",
                    "charged_paise", "uncollected_paise", "cost_paise", "avail_after"]
            values = [rec.get(c) for c in cols]
            await cur.execute(
                f"INSERT INTO usage (journal_id, {', '.join(cols)}) VALUES (%s{', %s' * len(cols)}) ON CONFLICT DO NOTHING",
                [journal_id, *[0 if v is None and c.endswith('_paise') else v for c, v in zip(cols, values)]])
            return True

    async def balance(self, customer: str) -> int:
        """What the customer has left: minus the sum of their wallet's postings (a credit balance)."""
        async with self.lock:
            cur = await self.conn.execute(
                "SELECT -coalesce(sum(p.amount), 0) FROM postings p JOIN accounts a ON a.id = p.account_id WHERE a.name = %s",
                (f"wallet:{customer}",))
            return int((await cur.fetchone())[0])

    async def trial_balance(self) -> int:
        """Sum of every posting. Anything but zero means the books are broken."""
        async with self.lock:
            cur = await self.conn.execute("SELECT coalesce(sum(amount), 0) FROM postings")
            return int((await cur.fetchone())[0])


async def drain_outbox(r, keys, ledger: Ledger, batch: int = 200) -> int:
    """Move usage records from the Redis outbox into Postgres. At-least-once, idempotent on attempt_id.

    A record is moved to a processing list before it is written and removed only after the write
    commits. A failed write or a crash in between leaves it there, and the next drain writes it
    first, before taking anything new from the outbox.
    """
    n = await recover_processing(r, keys, ledger)
    for _ in range(batch):
        raw = await r.lmove(keys.outbox, keys.processing, "LEFT", "RIGHT")
        if raw is None:
            break
        await ledger.record_usage(json.loads(raw))
        await r.lrem(keys.processing, 1, raw)
        n += 1
    return n


async def recover_processing(r, keys, ledger: Ledger) -> int:
    """Write the records left in the processing list by a failed write or a crashed drainer."""
    n = 0
    for raw in await r.lrange(keys.processing, 0, -1):
        await ledger.record_usage(json.loads(raw))
        await r.lrem(keys.processing, 1, raw)
        n += 1
    return n


async def drain_forever(r, keys, ledger: Ledger, idle_s: float = 0.05, backoff_s: float = 1.0) -> None:
    """The gateway's drain loop. A failed write leaves its record in the processing list (it is
    retried first on the next pass), and the loop backs off and keeps going."""
    while True:
        try:
            if not await drain_outbox(r, keys, ledger):
                await asyncio.sleep(idle_s)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - keep draining; records stay in Redis until written
            log.exception("outbox drain failed; retrying")
            await asyncio.sleep(backoff_s)
