import {
  isFindings, isProfiles, isResults, isRunList, isSnapshot, isStackState, isStartResponse,
  isStatus, isApiError,
  type Finding, type Overrides, type Profile, type Results, type RunListItem, type Snapshot,
  type StackState, type Status,
} from "./types";

export type FetchFn = (url: string, init?: RequestInit) => Promise<Response>;

/** An error answer of the harness: `{error, message}` with its HTTP status. */
export class HarnessError extends Error {
  constructor(public readonly error: string, message: string, public readonly status: number) {
    super(message);
    this.name = "HarnessError";
  }
}

export interface StreamHandle {
  close(): void;
  readonly closed: boolean;
  /** Resolves when the stream has ended or been closed. */
  readonly done: Promise<void>;
}

export type StreamFn = (
  id: string,
  onSnapshot: (s: Snapshot) => void,
  onEnded: (s: Status) => void,
  onError?: (e: unknown) => void,
) => StreamHandle;

/** Splits an SSE byte stream into {event, data} messages (one blank line ends one). */
export async function* sseMessages(body: ReadableStream<Uint8Array>): AsyncGenerator<{ event: string; data: string }> {
  const reader = body.getReader();
  const dec = new TextDecoder();
  let buf = "";
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      buf += dec.decode(value, { stream: true }).replace(/\r\n/g, "\n");
      for (let i = buf.indexOf("\n\n"); i >= 0; i = buf.indexOf("\n\n")) {
        const block = buf.slice(0, i);
        buf = buf.slice(i + 2);
        let event = "message";
        const data: string[] = [];
        for (const line of block.split("\n")) {
          if (line.startsWith(":")) continue;
          if (line.startsWith("event:")) event = line.slice(6).trim();
          else if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
        }
        if (data.length) yield { event, data: data.join("\n") };
      }
    }
  } finally {
    reader.cancel().catch(() => {});
  }
}

/** The client for plan 10's control API; `base` is "/harness" in the browser. */
export function createHarness(base = "/harness", fetchImpl: FetchFn = (url, init) => fetch(url, init)) {
  async function call<T>(method: string, path: string, guard: (v: unknown) => v is T, body?: unknown): Promise<T> {
    const res = await fetchImpl(base + path, {
      method,
      headers: body === undefined ? undefined : { "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    let json: unknown;
    try { json = await res.json(); } catch { json = undefined; }
    if (!res.ok) {
      if (isApiError(json)) throw new HarnessError(json.error, json.message, res.status);
      throw new HarnessError("http_" + res.status, `HTTP ${res.status}`, res.status);
    }
    if (!guard(json)) throw new HarnessError("bad_response", `${method} ${path}: unexpected response shape`, res.status);
    return json;
  }

  return {
    profiles: (): Promise<Profile[]> => call("GET", "/profiles", isProfiles),
    runs: (): Promise<RunListItem[]> => call("GET", "/runs", isRunList),
    status: (id: string): Promise<Status> => call("GET", `/runs/${id}`, isStatus),
    metrics: (id: string): Promise<Snapshot> => call("GET", `/runs/${id}/metrics`, isSnapshot),
    findings: (id: string): Promise<Finding[]> => call("GET", `/runs/${id}/findings`, isFindings),
    results: (id: string): Promise<Results> => call("GET", `/runs/${id}/results`, isResults),
    stop: (id: string): Promise<Status> => call("POST", `/runs/${id}/stop`, isStatus, {}),
    stack: (): Promise<StackState> => call("GET", "/stack", isStackState),
    resetStack: (): Promise<StackState> => call("POST", "/stack/reset", isStackState, {}),

    /** Starts a run; resolves to its id. `seed` and `overrides` are left out when undefined. */
    async start(profile: string, seed?: number, overrides?: Overrides): Promise<string> {
      const body: Record<string, unknown> = { profile };
      if (seed !== undefined) body.seed = seed;
      if (overrides !== undefined) body.overrides = overrides;
      return (await call("POST", "/runs", isStartResponse, body)).run_id;
    },

    /**
     * Follows `GET /runs/{id}/metrics/stream`: `onSnapshot` for each `snapshot` event, then
     * `onEnded` once with the final Status, and the stream is closed. Uses fetch rather than
     * EventSource so it behaves the same in the browser and under test, and never auto-reconnects
     * (a reconnect would replay `ended`).
     */
    stream: ((id, onSnapshot, onEnded, onError) => {
      const ac = new AbortController();
      let closed = false;
      const finish = () => { closed = true; ac.abort(); };
      const done = (async () => {
        try {
          const res = await fetchImpl(`${base}/runs/${id}/metrics/stream`, {
            headers: { Accept: "text/event-stream" }, signal: ac.signal,
          });
          if (!res.ok || !res.body) {
            let j: unknown; try { j = await res.json(); } catch { /* not json */ }
            throw isApiError(j) ? new HarnessError(j.error, j.message, res.status) : new HarnessError("http_" + res.status, `HTTP ${res.status}`, res.status);
          }
          for await (const m of sseMessages(res.body)) {
            if (closed) break;
            let parsed: unknown;
            try { parsed = JSON.parse(m.data); } catch { continue; }
            if (m.event === "snapshot" && isSnapshot(parsed)) onSnapshot(parsed);
            else if (m.event === "ended" && isStatus(parsed)) { finish(); onEnded(parsed); break; }
          }
        } catch (e) {
          if (!closed) onError?.(e);
        } finally {
          closed = true;
        }
      })();
      return { close: finish, get closed() { return closed; }, done };
    }) as StreamFn,
  };
}

export type Harness = ReturnType<typeof createHarness>;
export const harness: Harness = createHarness("/harness");
