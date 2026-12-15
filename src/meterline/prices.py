"""Pinned prices and cost arithmetic.

All money is integer paise. Rates are paise per million tokens, so a request's amount is
ceil((rate_in * prompt + rate_out * completion) / 1e6): integer maths, rounded up once per request.
"""

from __future__ import annotations

from dataclasses import dataclass

PER = 1_000_000


def amount(rate_in: int, rate_out: int, prompt_tokens: int, completion_tokens: int) -> int:
    """Paise owed for one request, rounded up to the next paisa."""
    return -(-(rate_in * prompt_tokens + rate_out * completion_tokens) // PER)


@dataclass(frozen=True)
class Deployment:
    """One upstream that can serve a public model: a LiteLLM model string plus what it costs us."""

    name: str
    litellm_model: str
    cost_in: int
    cost_out: int
    api_base: str | None = None
    api_key_env: str | None = None

    def cost(self, prompt_tokens: int, completion_tokens: int) -> int:
        return amount(self.cost_in, self.cost_out, prompt_tokens, completion_tokens)


@dataclass(frozen=True)
class Model:
    """A public model name clients ask for, what we sell it at, and the upstreams behind it in order."""

    name: str
    sell_in: int
    sell_out: int
    deployments: tuple[Deployment, ...]
    max_output: int = 1024
    default_max_tokens: int = 512

    def price(self, prompt_tokens: int, completion_tokens: int) -> int:
        return amount(self.sell_in, self.sell_out, prompt_tokens, completion_tokens)


def prompt_bound(estimate: int, margin: float, pad: int) -> int:
    """Upper bound on the prompt tokens the provider will report, given our tokenizer's estimate."""
    return int(estimate * (1 + margin)) + pad + 1
