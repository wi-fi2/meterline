// Minimal client for the meterline gateway. Uses the platform fetch; no runtime dependencies.

export interface ChatMessage {
  role: "system" | "user" | "assistant" | "tool";
  content: string;
}

export interface Usage {
  prompt_tokens: number;
  completion_tokens: number;
  total_tokens: number;
}

/** What the gateway charged for the request, in integer paise. */
export interface Charge {
  charged_paise: number;
  uncollected_paise?: number;
  balance_paise: number;
}

export interface ChatRequest {
  model: string;
  messages: ChatMessage[];
  max_tokens?: number;
  temperature?: number;
  /** Retries with the same key are charged once; a completed response is replayed. */
  idempotencyKey?: string;
  signal?: AbortSignal;
}

export type StreamEvent =
  | { type: "delta"; text: string }
  | { type: "done"; usage: Usage; charge: Charge; replayed: boolean };

export interface ClientOptions {
  baseUrl: string;
  customerId: string;
  agentId?: string;
  tool?: string;
  fetch?: typeof fetch;
}

export class MeterlineError extends Error {
  readonly status: number;
  readonly type: string;
  readonly body: unknown;

  constructor(status: number, type: string, message: string, body: unknown) {
    super(message);
    this.name = "MeterlineError";
    this.status = status;
    this.type = type;
    this.body = body;
  }
}

/** HTTP 402: the wallet cannot cover the request's worst-case price. */
export class InsufficientBalanceError extends MeterlineError {
  readonly availablePaise: number;
  readonly requiredPaise: number;

  constructor(body: { error: { message: string; available_paise: number; required_paise: number } }) {
    super(402, "insufficient_balance", body.error.message, body);
    this.name = "InsufficientBalanceError";
    this.availablePaise = body.error.available_paise;
    this.requiredPaise = body.error.required_paise;
  }
}

/** Split a server-sent-event byte stream into `data:` payloads. Events may span chunk boundaries. */
export async function* sseData(body: ReadableStream<Uint8Array>): AsyncGenerator<string> {
  const decoder = new TextDecoder();
  let buffer = "";
  for await (const chunk of body) {
    buffer += decoder.decode(chunk, { stream: true });
    let end: number;
    while ((end = buffer.indexOf("\n\n")) !== -1) {
      const event = buffer.slice(0, end);
      buffer = buffer.slice(end + 2);
      const data = event
        .split("\n")
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5).trimStart())
        .join("\n");
      if (data) yield data;
    }
  }
}

export class Meterline {
  readonly options: ClientOptions;

  constructor(options: ClientOptions) {
    this.options = { ...options, baseUrl: options.baseUrl.replace(/\/$/, "") };
  }

  private headers(req: ChatRequest): Record<string, string> {
    const h: Record<string, string> = { "content-type": "application/json", "x-customer-id": this.options.customerId };
    if (this.options.agentId) h["x-agent-id"] = this.options.agentId;
    if (this.options.tool) h["x-tool"] = this.options.tool;
    if (req.idempotencyKey) h["idempotency-key"] = req.idempotencyKey;
    return h;
  }

  private async post(req: ChatRequest, stream: boolean): Promise<Response> {
    const { idempotencyKey: _key, signal, ...body } = req;
    const doFetch = this.options.fetch ?? fetch;
    const resp = await doFetch(`${this.options.baseUrl}/v1/chat/completions`, {
      method: "POST",
      headers: this.headers(req),
      body: JSON.stringify({ ...body, stream }),
      signal,
    });
    if (!resp.ok) {
      const err = (await resp.json().catch(() => ({ error: { type: "unknown", message: resp.statusText } }))) as any;
      if (resp.status === 402) throw new InsufficientBalanceError(err);
      throw new MeterlineError(resp.status, err?.error?.type ?? "unknown", err?.error?.message ?? resp.statusText, err);
    }
    return resp;
  }

  /** Stream a completion. Ends with one `done` event carrying usage and what was charged. */
  async *stream(req: ChatRequest): AsyncGenerator<StreamEvent> {
    const resp = await this.post(req, true);
    const replayed = resp.headers.get("x-meterline-replayed") === "true";
    for await (const data of sseData(resp.body!)) {
      if (data === "[DONE]") return;
      const ev = JSON.parse(data);
      if (ev.error) throw new MeterlineError(502, ev.error.type, ev.error.message, ev);
      if (ev.usage) {
        yield { type: "done", usage: ev.usage, charge: ev.meterline, replayed };
      } else {
        const text = ev.choices?.[0]?.delta?.content;
        if (text) yield { type: "delta", text };
      }
    }
  }

  /** Non-streaming completion. */
  async chat(req: ChatRequest): Promise<{ text: string; usage: Usage; charge: Charge }> {
    const body = (await (await this.post(req, false)).json()) as any;
    return { text: body.choices[0].message.content, usage: body.usage, charge: body.meterline };
  }

  async balance(): Promise<{ available_paise: number; held_paise: number; open_holds: number }> {
    const doFetch = this.options.fetch ?? fetch;
    const resp = await doFetch(`${this.options.baseUrl}/v1/wallets/${encodeURIComponent(this.options.customerId)}`);
    return (await resp.json()) as any;
  }
}
