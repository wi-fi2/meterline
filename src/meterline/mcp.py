"""A read-only MCP server over stdio: per-customer usage and margin for an agent to query.

Newline-delimited JSON-RPC 2.0, the MCP stdio transport, with no SDK. The database session is
read-only (`default_transaction_read_only`), so no tool can change the ledger.
"""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import datetime

import psycopg

from .attribution import invoice, margin_report

PROTOCOL = "2025-06-18"
WINDOW = {"since": {"type": "string", "description": "ISO-8601 start (inclusive)"},
          "until": {"type": "string", "description": "ISO-8601 end (exclusive)"}}
TOOLS = [
    {"name": "customer_usage", "description": "One customer's charges in a period, by model, agent and tool, with opening and "
     "closing prepaid balance. Amounts are integer paise (INR).",
     "inputSchema": {"type": "object", "properties": {"customer_id": {"type": "string"}, **WINDOW}, "required": ["customer_id"]}},
    {"name": "margin_report", "description": "Revenue, upstream cost and margin per customer in a period, from the ledger.",
     "inputSchema": {"type": "object", "properties": WINDOW}},
]


def _ts(v):
    return datetime.fromisoformat(v) if v else None


async def handle(conn, msg: dict) -> dict | None:
    method, mid = msg.get("method"), msg.get("id")
    if mid is None:  # a notification: nothing to answer
        return None
    try:
        if method == "initialize":
            result = {"protocolVersion": PROTOCOL, "capabilities": {"tools": {}},
                      "serverInfo": {"name": "meterline", "version": "0.1.0"}}
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            name, args = msg["params"]["name"], msg["params"].get("arguments") or {}
            if name == "customer_usage":
                data = await invoice(conn, args["customer_id"], _ts(args.get("since")), _ts(args.get("until")))
            elif name == "margin_report":
                data = await margin_report(conn, _ts(args.get("since")), _ts(args.get("until")))
            else:
                return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32602, "message": f"unknown tool {name}"}}
            result = {"content": [{"type": "text", "text": json.dumps(data, default=str)}], "structuredContent": {"result": data}}
        else:
            return {"jsonrpc": "2.0", "id": mid, "error": {"code": -32601, "message": f"method not found: {method}"}}
    except Exception as e:  # noqa: BLE001 - tool errors go back to the model, not to stderr
        result = {"content": [{"type": "text", "text": f"{type(e).__name__}: {e}"}], "isError": True}
    return {"jsonrpc": "2.0", "id": mid, "result": result}


async def serve(database_url: str, reader=None, writer=None) -> None:
    conn = await psycopg.AsyncConnection.connect(database_url, autocommit=True)
    await conn.execute("SET default_transaction_read_only = on")
    loop = asyncio.get_running_loop()
    read = reader or (lambda: loop.run_in_executor(None, sys.stdin.readline))
    write = writer or (lambda s: (sys.stdout.write(s + "\n"), sys.stdout.flush()))
    try:
        while line := await read():
            if not line.strip():
                continue
            reply = await handle(conn, json.loads(line))
            if reply is not None:
                write(json.dumps(reply, default=str))
    finally:
        await conn.close()
