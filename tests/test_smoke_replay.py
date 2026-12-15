"""The live smoke test, replayed from its recorded provider responses: no network, no keys.

Every request that got usage from a real provider must be served again from the cache and
charged exactly what the live run charged.
"""

import json
from argparse import Namespace
from pathlib import Path

import pytest

from meterline.smoke import run

LIVE = Path("results/smoke.json")


@pytest.mark.skipif(not LIVE.exists(), reason="no recorded live run")
async def test_recorded_live_responses_replay_to_the_same_charges(pg_server, redis_server, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", pg_server)
    monkeypatch.setenv("REDIS_URL", redis_server)
    live = json.loads(LIVE.read_text())
    args = Namespace(config=live["config"], n=len(live["primary"]["rows"]), n_fallback=len(live["fallback"]["rows"]),
                     cache="data/live_cache", replay=True, max_tokens=live["max_tokens"], pause=0)
    replayed = await run(args)
    for part in ("primary", "fallback"):
        was = [r for r in live[part]["rows"] if r.get("reported_prompt_tokens") and not r.get("error")]
        assert was
        for r in was:
            got = replayed[part]["rows"][live[part]["rows"].index(r)]
            assert (got["deployment"], got["reported_prompt_tokens"], got["reported_completion_tokens"], got["charged_paise"]) == (
                r["deployment"], r["reported_prompt_tokens"], r["reported_completion_tokens"], r["charged_paise"])
        assert replayed[part]["books"]["drift_paise"] == 0 and replayed[part]["books"]["trial_balance_paise"] == 0
