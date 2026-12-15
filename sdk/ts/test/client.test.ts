import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { test } from "node:test";

import { InsufficientBalanceError, Meterline } from "../src/index.ts";

// A stand-in gateway: streams SSE split at awkward byte boundaries, or refuses with 402.
async function withServer(handler: (req: IncomingMessage, body: any, res: ServerResponse) => void, fn: (url: string) => Promise<void>) {
  const server = createServer((req, res) => {
    let raw = "";
    req.on("data", (c) => (raw += c));
    req.on("end", () => handler(req, raw ? JSON.parse(raw) : null, res));
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  try {
    await fn(`http://127.0.0.1:${(server.address() as AddressInfo).port}`);
  } finally {
    server.close();
  }
}

test("streams deltas across chunk boundaries and ends with usage and charge", async () => {
  const seen: Record<string, string | undefined> = {};
  await withServer(
    (req, body, res) => {
      seen.customer = req.headers["x-customer-id"] as string;
      seen.key = req.headers["idempotency-key"] as string;
      seen.stream = String(body.stream);
      res.writeHead(200, { "content-type": "text/event-stream" });
      const sse =
        `data: ${JSON.stringify({ choices: [{ delta: { content: "Hel" } }] })}\n\n` +
        `data: ${JSON.stringify({ choices: [{ delta: { content: "lo ₹" } }] })}\n\n` +
        `data: ${JSON.stringify({ choices: [], usage: { prompt_tokens: 5, completion_tokens: 3, total_tokens: 8 }, meterline: { charged_paise: 2, balance_paise: 98 } })}\n\n` +
        "data: [DONE]\n\n";
      const bytes = Buffer.from(sse);
      // Cut inside an event and inside the multi-byte ₹.
      const cut1 = bytes.indexOf(Buffer.from("lo ")) + 4;
      res.write(bytes.subarray(0, 7));
      res.write(bytes.subarray(7, cut1));
      res.end(bytes.subarray(cut1));
    },
    async (url) => {
      const client = new Meterline({ baseUrl: url, customerId: "acme" });
      const events = [];
      for await (const ev of client.stream({ model: "m", messages: [{ role: "user", content: "hi" }], idempotencyKey: "k1" })) {
        events.push(ev);
      }
      assert.equal(events.filter((e) => e.type === "delta").map((e) => (e as any).text).join(""), "Hello ₹");
      const done = events.at(-1) as any;
      assert.equal(done.type, "done");
      assert.equal(done.charge.charged_paise, 2);
      assert.equal(done.usage.total_tokens, 8);
      assert.deepEqual(seen, { customer: "acme", key: "k1", stream: "true" });
    },
  );
});

test("a 402 becomes InsufficientBalanceError with the amounts", async () => {
  await withServer(
    (_req, _body, res) => {
      res.writeHead(402, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: { type: "insufficient_balance", message: "too low", available_paise: 3, required_paise: 20 } }));
    },
    async (url) => {
      const client = new Meterline({ baseUrl: url, customerId: "acme" });
      await assert.rejects(client.chat({ model: "m", messages: [{ role: "user", content: "hi" }] }), (err: unknown) => {
        assert.ok(err instanceof InsufficientBalanceError);
        assert.equal(err.availablePaise, 3);
        assert.equal(err.requiredPaise, 20);
        return true;
      });
    },
  );
});
