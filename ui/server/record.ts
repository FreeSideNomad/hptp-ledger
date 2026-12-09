// `bun run record --out <dir>`: the UI server with its proxies, writing each answer into <dir>
// as JSON lines (format in README, "Recordings"). Use the UI as normal; stop with Ctrl-C.
import { appendFileSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import { DEFAULT_HARNESS, DEFAULT_PROM, parseArgs, startServer, type Recorder } from "./serve";

export function createRecorder(dir: string, now: () => number = () => performance.now()): Recorder {
  mkdirSync(dir, { recursive: true });
  const t0 = now();
  const write = (file: string, row: object) =>
    appendFileSync(join(dir, file), JSON.stringify({ t_ms: Math.round(now() - t0), ...row }) + "\n");
  return {
    harness: (r) => write("harness.jsonl", r),
    stream: (r) => write("stream.jsonl", r),
    prom: (r) => write("prom.jsonl", r),
  };
}

if (import.meta.main) {
  const o = parseArgs(process.argv.slice(2));
  if (!o.out) { console.error("usage: bun run record --out <dir>"); process.exit(2); }
  const s = startServer({ ...o, dev: o.dev, recorder: createRecorder(o.out) });
  console.log(`recording ${process.env.HARNESS_URL ?? DEFAULT_HARNESS} and ${process.env.PROM_URL ?? DEFAULT_PROM} into ${o.out}; UI on http://127.0.0.1:${s.port}`);
}
