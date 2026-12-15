"""Build data/oasst1_pairs.jsonl from the OpenAssistant oasst1 validation split (Apache-2.0).

Each line is one English conversation opener and its top-ranked assistant reply. The load test sends
the prompt and the mock upstream streams the reply back, so request and response lengths follow a
real chat distribution. Run once; the output is committed.
"""

import json
import sys
import time
import urllib.request
from pathlib import Path

URL = "https://datasets-server.huggingface.co/rows?dataset=OpenAssistant/oasst1&config=default&split=validation&offset={}&length=100"


def rows():
    offset, total = 0, None
    while total is None or offset < total:
        for attempt in range(5):
            try:
                with urllib.request.urlopen(URL.format(offset), timeout=60) as r:
                    page = json.load(r)
                break
            except Exception as e:  # noqa: BLE001 - network retries
                print(f"retry {offset}: {e}", file=sys.stderr)
                time.sleep(2 + attempt * 3)
        else:
            raise SystemExit(f"could not fetch offset {offset}")
        total = page["num_rows_total"]
        yield from (r["row"] for r in page["rows"])
        offset += 100


def main(out: str = "data/oasst1_pairs.jsonl") -> None:
    msgs = list(rows())
    roots = {m["message_id"]: m for m in msgs
             if m["parent_id"] in (None, "None") and m["role"] == "prompter" and m["lang"] == "en" and str(m["deleted"]) == "False"}
    best: dict[str, dict] = {}
    for m in msgs:
        if m["role"] == "assistant" and m["parent_id"] in roots and str(m["rank"]) in ("0", "0.0"):
            best[m["parent_id"]] = m
    with Path(out).open("w") as f:
        for pid, reply in sorted(best.items()):
            f.write(json.dumps({"id": pid, "prompt": roots[pid]["text"], "reply": reply["text"]}, ensure_ascii=False) + "\n")
    print(f"{len(msgs)} messages, {len(roots)} English openers, {len(best)} with a rank-0 reply -> {out}")


if __name__ == "__main__":
    main(*sys.argv[1:])
