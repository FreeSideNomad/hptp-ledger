// Replay of a recorded session (format documented in README, "Recordings").
import { join } from "node:path";

interface HarnessRow { t_ms: number; method: string; path: string; status: number; body: unknown }
interface StreamRow { t_ms: number; event: string; data: unknown }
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

const sse = (event: string, data: unknown) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;
const notRecorded = (what: string) =>
  Response.json({ error: "not_recorded", message: `replay has no answer for ${what}` }, { status: 404 });

export async function loadReplay(dir: string) {
  const harness = await rows<HarnessRow>(dir, "harness.jsonl");
  const stream = await rows<StreamRow>(dir, "stream.jsonl");
  const prom = await rows<PromRow>(dir, "prom.jsonl");
  let t0: number | null = null; // the replay clock starts at the first request
  const elapsed = () => { t0 ??= performance.now(); return performance.now() - t0; };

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
      const row = latest(prom.filter((r) => r.query === query), t);
      if (!row) return notRecorded(`query ${query}`);
      return Response.json(row.body);
    },
    /** Each event is sent when its recorded spacing has passed since the stream opened. */
    stream(signal: AbortSignal): Response {
      elapsed();
      const enc = new TextEncoder();
      const start = performance.now();
      return new Response(new ReadableStream({
        async start(c) {
          for (const r of stream) {
            const wait = r.t_ms - (performance.now() - start);
            if (wait > 0) await new Promise((res) => setTimeout(res, wait));
            if (signal.aborted) return;
            c.enqueue(enc.encode(sse(r.event, r.data)));
          }
          c.close();
        },
      }), { headers: { "content-type": "text/event-stream", "cache-control": "no-cache" } });
    },
  };
}
