import json

import pytest

from meterline.cli import main


def run(capsys, *argv):
    main(list(argv))
    return [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]


async def test_topup_then_reconcile_flags_redis_drifting_from_the_ledger(db_url, redis_server, prefix, monkeypatch, capsys, r):
    monkeypatch.setenv("DATABASE_URL", db_url)
    monkeypatch.setenv("REDIS_URL", redis_server)
    monkeypatch.setenv("METERLINE_PREFIX", prefix)
    (out,) = await_in_thread(lambda: run(capsys, "topup", "acme", "500", "--id", "t1"))
    assert out["available_paise"] == 500 and out["ledger_balance_paise"] == 500
    with pytest.raises(SystemExit) as ok:
        await_in_thread(lambda: run(capsys, "reconcile"))
    assert ok.value.code == 0

    await r.incrby(f"{prefix}avail:{{acme}}", 7)  # Redis now promises money the ledger never received
    with pytest.raises(SystemExit) as bad:
        await_in_thread(lambda: run(capsys, "reconcile"))
    assert bad.value.code == 1


def await_in_thread(fn):
    """The CLI calls asyncio.run, which cannot nest inside this test's event loop."""
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(1) as pool:
        return pool.submit(fn).result()


@pytest.mark.parametrize("argv, out", [
    (["loadtest", "overdraw", "--quick"], "results/tmp"),
    (["loadtest", "all"], "results"),
    (["loadtest", "all", "--quick", "--out", "elsewhere"], "elsewhere"),
    (["smoke", "--replay"], "results/tmp/smoke-replay.json"),
    (["smoke"], "results/smoke.json"),
])
def test_quick_and_replayed_runs_do_not_overwrite_the_committed_results(argv, out):
    from meterline.cli import build_parser, default_out
    args = build_parser().parse_args(argv)
    default_out(args)
    assert args.out == out
