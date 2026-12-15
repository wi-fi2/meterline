"""Token counting before the call. The provider's reported usage is the bill; this is the estimate
the hold is sized from, and `meterline smoke` measures how far apart the two are."""

from __future__ import annotations

from functools import lru_cache

import litellm
import tiktoken

ESTIMATOR = "gpt-4o"  # o200k_base, run locally; LiteLLM's message overheads included


def count_messages(messages: list[dict]) -> int:
    return litellm.token_counter(model=ESTIMATOR, messages=messages)


@lru_cache(maxsize=1)
def _encoding() -> tiktoken.Encoding:
    return tiktoken.get_encoding("o200k_base")


def count_text(text: str) -> int:
    return len(_encoding().encode(text)) if text else 0


def split_tokens(text: str) -> list[tuple[str, int]]:
    """Text cut at token boundaries as (piece, tokens in piece); the mock upstream streams these.

    A multi-byte character can span tokens, so tokens are joined until the bytes decode.
    """
    enc = _encoding()
    pieces, buf, n = [], b"", 0
    for raw in enc.decode_tokens_bytes(enc.encode(text)):
        buf, n = buf + raw, n + 1
        try:
            pieces.append((buf.decode(), n))
        except UnicodeDecodeError:
            continue
        buf, n = b"", 0
    if buf:
        pieces.append((buf.decode(errors="replace"), n))
    return pieces
