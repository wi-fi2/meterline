# NOTICE: data/oasst1_pairs.jsonl

`oasst1_pairs.jsonl` is derived from the **OpenAssistant Conversations Dataset (oasst1)**,
<https://huggingface.co/datasets/OpenAssistant/oasst1>, released by the OpenAssistant project under
the Apache License, Version 2.0. A copy of that licence is in [`LICENSE-oasst1.txt`](LICENSE-oasst1.txt).
The rest of this repository is MIT-licensed (see `../LICENSE`); this file and the data file keep
the Apache-2.0 terms.

## What was extracted, and how it was changed

- Source: the `validation` split of oasst1 (`default` config), read through the Hugging Face
  datasets-server rows API by [`scripts/fetch_oasst1.py`](../scripts/fetch_oasst1.py).
- Kept: English (`lang == "en"`), non-deleted conversation openers (prompter messages with no
  parent), each paired with its rank-0 assistant reply. Openers without a rank-0 reply were dropped.
- Each line holds only the opener's `message_id` (as `id`), the opener text (`prompt`) and the
  reply text (`reply`). All other fields (ranks, labels, emoji, user ids, trees) were dropped.
- The message text itself is unchanged.
- Result: 186 lines, committed on 2026-12-16
  (SHA-256 `65f57cc41c6ecdcd2300213f263fcca4e26d92672046ed6ee7ad89c5b0eeb7ae`).

meterline uses these pairs only as load-test traffic: the prompt is sent to the gateway and the
mock upstream streams the reply back.
