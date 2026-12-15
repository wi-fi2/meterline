import json

from meterline.ledger import Ledger
from meterline.mcp import serve


async def test_mcp_tools_answer_from_the_ledger(db_url):
    led = await Ledger.connect(db_url)
    await led.migrate()
    await led.topup("acme", "t1", 1000)
    await led.record_usage({"attempt_id": "a1", "customer_id": "acme", "agent_id": "planner", "tool": "search", "model": "m",
                            "deployment": "d", "status": "completed", "prompt_tokens": 10, "completion_tokens": 5,
                            "charged_paise": 12, "cost_paise": 9})
    await led.close()

    requests = [{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}},
                {"jsonrpc": "2.0", "method": "notifications/initialized"},
                {"jsonrpc": "2.0", "id": 2, "method": "tools/list"},
                {"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                 "params": {"name": "customer_usage", "arguments": {"customer_id": "acme"}}},
                {"jsonrpc": "2.0", "id": 4, "method": "tools/call", "params": {"name": "margin_report", "arguments": {}}}]
    lines, out = [json.dumps(r) for r in requests] + [""], []

    async def read():
        return lines.pop(0)

    await serve(db_url, read, out.append)
    replies = {r["id"]: r for r in map(json.loads, out)}
    assert len(out) == 4  # the notification gets no reply
    assert {t["name"] for t in replies[2]["result"]["tools"]} == {"customer_usage", "margin_report"}
    usage = replies[3]["result"]["structuredContent"]["result"]
    assert usage["total_paise"] == 12 and usage["closing_balance_paise"] == 988
    assert replies[4]["result"]["structuredContent"]["result"][0]["margin_paise"] == 3

