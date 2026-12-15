import asyncio

from meterline.reserve import NaiveWallet, Wallet


async def funded(r, prefix, amount=100, customer="c"):
    w = Wallet(r, prefix)
    await w.topup(customer, "seed", amount)
    return w


async def test_concurrent_reserves_never_promise_more_than_the_balance(r, prefix):
    w = await funded(r, prefix, 100)
    results = await asyncio.gather(*(w.reserve("c", f"a{i}", 7) for i in range(200)))
    ok = [x for x in results if x.status == "ok"]
    assert len(ok) == 14  # floor(100 / 7)
    assert all(x.status == "insufficient" for x in results if x.status != "ok")
    assert await w.balance("c") == {"available_paise": 2, "held_paise": 98, "open_holds": 14}


async def test_naive_check_then_charge_overdraws_under_the_same_load(r, prefix):
    await Wallet(r, prefix).topup("c", "seed", 100)
    naive = NaiveWallet(r, prefix)

    async def request(i):
        if await naive.available("c") >= 7:
            await asyncio.sleep(0.01)  # the model call between check and charge
            return await naive.charge("c", 7, {"attempt_id": f"a{i}", "customer_id": "c"})

    await asyncio.gather(*(request(i) for i in range(200)))
    assert await naive.available("c") < 0


async def test_settle_charges_the_price_and_returns_the_rest_once(r, prefix):
    w = await funded(r, prefix, 100)
    assert (await w.reserve("c", "a", 40)).balance == 60
    s = await w.settle("c", "a", 25, {"attempt_id": "a", "customer_id": "c"})
    assert (s.status, s.charged, s.uncollected, s.balance) == ("ok", 25, 0, 75)
    again = await w.settle("c", "a", 25, {"attempt_id": "a", "customer_id": "c"})
    assert again.status == "unknown" and (await w.balance("c"))["available_paise"] == 75
    assert await r.llen(w.k.outbox) == 1  # one record per settled attempt, not per settle call


async def test_price_above_the_hold_is_taken_only_as_far_as_the_balance_reaches(r, prefix):
    w = await funded(r, prefix, 50)
    await w.reserve("c", "a", 40)
    s = await w.settle("c", "a", 45, {"attempt_id": "a", "customer_id": "c"})
    assert (s.charged, s.uncollected, s.balance) == (45, 0, 5)
    await w.reserve("c", "b", 5)
    s = await w.settle("c", "b", 12, {"attempt_id": "b", "customer_id": "c"})
    assert (s.charged, s.uncollected, s.balance) == (5, 7, 0)  # never below zero; the shortfall is recorded


async def test_release_returns_the_whole_hold(r, prefix):
    w = await funded(r, prefix, 100)
    await w.reserve("c", "a", 30)
    s = await w.release("c", "a", {"attempt_id": "a", "customer_id": "c"})
    assert (s.charged, s.balance) == (0, 100)


async def test_idempotency_key_blocks_duplicates_in_flight_and_replays_when_done(r, prefix):
    w = await funded(r, prefix, 100)
    assert (await w.reserve("c", "a1", 10, "key")).status == "ok"
    assert (await w.reserve("c", "a2", 10, "key")).status == "inflight"
    await w.settle("c", "a1", 4, {"attempt_id": "a1", "customer_id": "c"}, "key", response={"text": "hi"})
    dup = await w.reserve("c", "a3", 10, "key")
    assert dup.status == "done" and '"hi"' in dup.response
    assert (await w.balance("c"))["available_paise"] == 96


async def test_a_failed_attempt_frees_its_key_for_a_retry(r, prefix):
    w = await funded(r, prefix, 100)
    await w.reserve("c", "a1", 10, "key")
    await w.release("c", "a1", {"attempt_id": "a1", "customer_id": "c"}, "key")
    assert (await w.reserve("c", "a2", 10, "key")).status == "ok"


async def test_settling_a_stale_attempt_does_not_touch_the_newer_attempts_key(r, prefix):
    w = await funded(r, prefix, 100)
    await w.reserve("c", "a1", 10, "key")
    await w.release("c", "a1", {"attempt_id": "a1", "customer_id": "c"}, "key")
    await w.reserve("c", "a2", 10, "key")
    await w.settle("c", "a1", 0, {"attempt_id": "a1", "customer_id": "c"}, "key")  # late duplicate settle of a1
    assert (await w.reserve("c", "a3", 10, "key")).status == "inflight"


async def test_sweep_releases_expired_holds_and_their_keys(r, prefix):
    w = await funded(r, prefix, 100)
    w.hold_ttl_s = 60
    await w.reserve("c", "a", 30, "key")
    assert await w.sweep(now=0) == 0
    assert await w.sweep(now=10**10) == 1
    assert (await w.balance("c"))["available_paise"] == 100
    assert (await w.reserve("c", "b", 30, "key")).status == "ok"


async def test_topup_is_idempotent(r, prefix):
    w = Wallet(r, prefix)
    assert await w.topup("c", "t1", 500) == ("ok", 500)
    assert await w.topup("c", "t1", 500) == ("duplicate", 500)
