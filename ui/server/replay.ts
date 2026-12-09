// Replay of a recorded session (format documented in README, "Recordings").
import { join } from "node:path";

interface HarnessRow { t_ms: number; method: string; path: string; status: number; body: unknown }
interface StreamRow { t_ms: number; run?: string; event: string; data: unknown }
interface PromRow { t_ms: number; query: string; body: unknown }

async function rows<T>(dir: string, name: string): Promise<T[]> {
  const f = Bun.file(join(dir, name));
  if (!(await f.exists())) return [];
  const text = await f.text();
  return text.split("\n").filter((l) => l.trim()).map((l) => JSON.parse(l) as T)
    .sort((a, b) => (a as { t_ms: number }).t_ms - (b as { t_ms: number }).t_ms);
}

/** The latest row at or before `t`; the first row when none is that early. */
function latest<T extends { t_ms: number }>(list: T[], t: number): T | undefined {
  let pick = list[0];
  for (const r of list) { if (r.t_ms <= t) pick = r; else break; }
  return pick;
}

/** The form a worker query had before plan 11 grouped by `instance` too (`sum by (worker...`):
 *  recordings made before then hold only that form. Their answers carry no `instance` and read as
 *  one worker container, which they were. */
export const preContainersQuery = (query: string): string => query.replaceAll("by (instance, worker", "by (worker");

const sse = (event: string, data: unknown) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
const notRecorded = (what: string) =>
  Response.json({ error: "not_recorded", message: `replay has no answer for ${what}` }, { status: 404 });

export async function loadReplay(dir: string) {
  const harness = await rows<HarnessRow>(dir, "harness.jsonl");
  const stream = await rows<StreamRow>(dir, "stream.jsonl");
  const prom = await rows<PromRow>(dir, "prom.jsonl");
  // plain answers are rebased to the first recorded request, so a recording that starts late
  // does not delay them
  const base = Math.min(...[...harness, ...prom].map((r) => r.t_ms), Infinity);
  let t0: number | null = null; // the replay clock starts at the first request
  const elapsed = () => { t0 ??= performance.now(); return performance.now() - t0 + (Number.isFinite(base) ? base : 0); };

  return {
    /** `path` is the harness path with its query string, prefix already stripped. */
    harness(method: string, path: string): Response {
      const t = elapsed();
      const row = latest(harness.filter((r) => r.method === method && r.path === path), t);
      if (!row) return notRecorded(`${method} ${path}`);
      return Response.json(row.body, { status: row.status });
    },
    prom(query: string): Response {
      const t = elapsed();
      const old = preContainersQuery(query);
      const row = latest(prom.filter((r) => r.query === query), t) ?? latest(prom.filter((r) => r.query === old), t);
      if (!row) return notRecorded(`query ${query}`);
      return Response.json(row.body);
    },
    /** Only `run`'s rows (rows without a run id belong to every run), each sent when its spacing
     *  from that run's first row has passed since the stream opened. */
    stream(run: string, signal: AbortSignal): Response {
      elapsed();
      const enc = new TextEncoder();
      const mine = stream.filter((r) => r.run === undefined || r.run === run);
      const first = mine[0]?.t_ms ?? 0;
      const start = performance.now();
      let cancelled = false;
      return new Response(new ReadableStream({
        async start(c) {
          for (const r of mine) {
            const wait = r.t_ms - first - (performance.now() - start);
            if (wait > 0) await new Promise((res) => setTimeout(res, wait));
            if (cancelled || signal.aborted) return;
            c.enqueue(enc.encode(sse(r.event, r.data)));
          }
          if (!cancelled) c.close();
        },
        cancel() { cancelled = true; },
      }), { headers: { "content-type": "text/event-stream", "cache-control": "no-cache" } });
    },
  };
}
