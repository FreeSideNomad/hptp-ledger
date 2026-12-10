import {
  isFindings, isProfileReport, isProfiles, isResults, isRunList, isSnapshot, isStackState, isStartResponse,
  isStatus, isApiError,
  type Finding, type Overrides, type Profile, type ProfileReport, type Results, type RunListItem, type Snapshot,
  type StackState, type Status,
} from "./types";
import { sseMessages } from "./sse";

export type FetchFn = (url: string, init?: RequestInit) => Promise<Response>;

/** An error answer of the harness: `{error, message}` with its HTTP status. */
export class HarnessError extends Error {
  /** `runId`: the run not ended, with `run_active`. */
  constructor(public readonly error: string, message: string, public readonly status: number, public readonly runId?: string) {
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

/** The error of a non-2xx answer: its `{error, message}` body, or else (axum's plain-text 404
 *  and 405, a proxy's page) `http_<status>` with the body's text as the message. */
function errorOf(status: number, text: string): HarnessError {
  let j: unknown;
  try { j = JSON.parse(text); } catch { /* not JSON */ }
  if (isApiError(j)) return new HarnessError(j.error, j.message, status, j.run_id);
  return new HarnessError("http_" + status, text.trim() || `HTTP ${status}`, status);
}

/** The client for plan 10's control API; `base` is "/harness" in the browser. */
export function createHarness(base = "/harness", fetchImpl: FetchFn = (url, init) => fetch(url, init)) {
  async function call<T>(method: string, path: string, guard: (v: unknown) => v is T, body?: unknown): Promise<T> {
    const res = await fetchImpl(base + path, {
      method,
      headers: body === undefined ? undefined : { "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    if (!res.ok) throw errorOf(res.status, text);
    let json: unknown;
    try { json = JSON.parse(text); } catch { json = undefined; } // POST /stack/reset: 202, empty body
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
    /** The URL of one of the run's report files (`flame-*.svg`, `auto_explain.log`,
     *  `profile.md`), served by `GET /runs/{id}/files/{name}`: for a link, not fetched here. */
    fileUrl: (id: string, name: string): string =>
      `${base}/runs/${encodeURIComponent(id)}/files/${encodeURIComponent(name)}`,
    /** The run's `profile.json` (profiling spec, "The per-run profile report"). */
    profile: (id: string): Promise<ProfileReport> => call("GET", `/runs/${id}/profile`, isProfileReport),
    /** Sends `{}` so the POST carries Content-Type: application/json, which plan 10 requires. */
    stop: (id: string): Promise<Status> => call("POST", `/runs/${id}/stop`, isStatus, {}),
    stack: (): Promise<StackState> => call("GET", "/stack", isStackState),
    /** `202` at once with an empty body (progress is in `stack()`). Sends `{}` so the POST carries
     *  Content-Type: application/json, which plan 10 requires. */
    resetStack: async (): Promise<void> => { await call("POST", "/stack/reset", (_v: unknown): _v is unknown => true, {}); },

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
          if (!res.ok || !res.body) throw errorOf(res.status, await res.text().catch(() => ""));
          let sawEnd = false;
          const bad = (what: string) => new HarnessError("bad_event", `${what} on the stream of ${id}`, 0);
          for await (const m of sseMessages(res.body)) {
            if (closed) break;
            let parsed: unknown;
            try { parsed = JSON.parse(m.data); } catch { throw bad(`unparsable ${m.event} event`); }
            if (m.event === "snapshot") {
              if (!isSnapshot(parsed)) throw bad("invalid snapshot");
              onSnapshot(parsed);
            } else if (m.event === "ended") {
              if (!isStatus(parsed)) throw bad("invalid ended status");
              sawEnd = true; finish(); onEnded(parsed); break;
            }
          }
          if (!sawEnd && !closed) throw new HarnessError("stream_closed", `the stream of ${id} closed without ended`, 0);
        } catch (e) {
          const wasOpen = !closed;
          finish();
          if (wasOpen) onError?.(e);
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
