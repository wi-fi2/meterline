import pytest

from meterline.config import Config
from meterline.prices import amount, prompt_bound
from meterline.tokens import count_text, split_tokens
from meterline.upstream import Breaker


def test_amounts_are_integer_paise_rounded_up_once_per_request():
    assert amount(25000, 100000, 37, 60) == 7          # 6.925 paise -> 7
    assert amount(25000, 100000, 40, 0) == 1           # 1.0 exactly -> 1, not 2
    assert amount(660, 2640, 1, 1) == 1                # any non-zero use costs at least a paisa
    assert amount(660, 2640, 0, 0) == 0


def test_prompt_bound_is_never_below_the_estimate():
    assert all(prompt_bound(n, 0.1, 16) > n for n in range(0, 5000, 97))


def test_token_pieces_rejoin_to_the_text_and_count_every_token():
    text = "Prices in ₹ and emoji 🧾 split across tokens."
    pieces = split_tokens(text)
    assert "".join(p for p, _ in pieces) == text
    assert sum(n for _, n in pieces) == count_text(text)


def test_breaker_opens_after_consecutive_failures_and_half_opens_after_cooldown():
    now = [0.0]
    b = Breaker(failures=3, cooldown=10, clock=lambda: now[0])
    for _ in range(2):
        b.failure()
    b.success()  # a success resets the count
    for _ in range(3):
        assert b.allow()
        b.failure()
    assert b.state == "open" and not b.allow()
    now[0] = 10
    assert b.allow() and not b.allow()  # one trial at a time
    b.failure()
    assert b.state == "open"  # the trial failed: open again for a full cooldown
    now[0] = 20
    assert b.allow()
    b.success()
    assert b.state == "closed"


def test_config_refuses_a_request_timeout_the_sweeper_could_outlive():
    with pytest.raises(ValueError):
        Config(models={}, hold_ttl_s=60, request_timeout_s=120)


def test_smoke_results_never_record_the_provider_account_id():
    from meterline.smoke import redact
    msg = "Rate limit reached for model `m` in organization `org_9fakeid` service tier `on_demand`"
    assert redact(msg) == "Rate limit reached for model `m` in organization `org_<redacted>` service tier `on_demand`"
    assert redact("org_<redacted>") == "org_<redacted>"
