// Tasks 4-7 against real recordings: every directory test/fixtures/<profile>-<date>/ made by
// `bun run record` is (1) checked structurally against types.ts, (2) replayed through the real
// UI server (server/replay.ts) into the real client, stores and components.
import { afterAll, afterEach, beforeAll, describe, expect, mock, test } from "bun:test";
import { cleanup, render, waitFor, within } from "@testing-library/react";
import { readdirSync, statSync } from "node:fs";
import { join } from "node:path";
import { startServer } from "../server/serve";
import { preContainersQuery } from "../server/replay";
import { createHarness } from "../src/api/harness";
import * as t from "../src/api/types";
import { QUERIES, buildQuery, poll } from "../src/prom/queries";
import { createRunStore, runStore } from "../src/store/run";
import { createHistoryStore, historyStore } from "../src/store/history";
import { promStore } from "../src/store/prom";
import { fixture } from "./fixtures";

const uplotCalls: unknown[] = [];
mock.module("uplot", () => ({
  default: class {
    constructor(o: unknown, d: unknown) { uplotCalls.push([o, d]); }
    setData() {} setSize() {} destroy() {}
  },
}));
const { Diagram } = await import("../src/ui/live/Diagram");
const { Kpis } = await import("../src/ui/live/Kpis");
const { Findings } = await import("../src/ui/live/Findings");
const { Compare } = await import("../src/ui/history/History");
const { StartForm } = await import("../src/ui/control/ControlPanel");

/** The profiling queries (stages, consume) and the batch queries postdate the recording: the UI sends them, the recording lacks them. */
const PROFILING_NODES = ["stages", "consume", "batch"];
/** The per-command queue's worker queries: in the recording, no longer sent (batch intake removed the queue). */
const REMOVED_METRICS = ["hptp_worker_commands_total", "hptp_worker_handle_seconds"];
/** Queries added after the recording, by `node.field`: recon by query's days pending, held accounts, pass p99 and discrepancies. */
const LATER = ["recon.days_pending", "recon.held", "recon.pass_p99", "recon.discrepancies"];
const recorded = (key: string) => !PROFILING_NODES.includes(key.split(".")[0]!) && !LATER.includes(key);
const root = join(import.meta.dir, "fixtures");
const recordings = readdirSync(root).filter((d) => statSync(join(root, d)).isDirectory());

// with no recording the suites below would be generated empty and pass
test("at least one recording", () => expect(recordings.length).toBeGreaterThan(0));

interface HRow { t_ms: number; method: string; path: string; status: number; body: any }
interface SRow { t_ms: number; run: string; event: string; data: any }
interface PRow { t_ms: number; query: string; body: any }
const jsonl = async <T,>(dir: string, f: string): Promise<T[]> =>
  (await Bun.file(join(root, dir, f)).text()).split("\n").filter(Boolean).map((l) => JSON.parse(l) as T);

// One entry per route plan 10 serves, as the recording names them: the guard of its body.
const ID = "[^/]+";
const routes: Array<{ name: string; method: string; path: RegExp; status: number[]; guard: (v: unknown) => boolean }> = [
  { name: "GET /profiles", method: "GET", path: /^\/profiles$/, status: [200], guard: t.isProfiles },
  { name: "GET /runs", method: "GET", path: /^\/runs$/, status: [200], guard: t.isRunList },
  { name: "POST /runs", method: "POST", path: /^\/runs$/, status: [201], guard: t.isStartResponse },
  { name: "GET /runs/{id}", method: "GET", path: new RegExp(`^/runs/${ID}$`), status: [200], guard: t.isStatus },
  { name: "POST /runs/{id}/stop", method: "POST", path: new RegExp(`^/runs/${ID}/stop$`), status: [202], guard: t.isStatus },
  { name: "GET /runs/{id}/findings", method: "GET", path: new RegExp(`^/runs/${ID}/findings$`), status: [200], guard: t.isFindings },
  { name: "GET /runs/{id}/results", method: "GET", path: new RegExp(`^/runs/${ID}/results$`), status: [200], guard: t.isResults },
  { name: "GET /stack", method: "GET", path: /^\/stack$/, status: [200], guard: t.isStackState },
  { name: "POST /stack/reset", method: "POST", path: /^\/stack\/reset$/, status: [202], guard: (v) => v === "" },
];
const routeOf = (r: { method: string; path: string }) => routes.find((x) => x.method === r.method && x.path.test(r.path.split("?")[0]!));

// Every key path of a value, arrays collapsed, values ignored.
const keyPaths = (v: unknown, p = "", out = new Set<string>()): Set<string> => {
  if (Array.isArray(v)) for (const x of v) keyPaths(x, p + "[]", out);
  else if (v && typeof v === "object") for (const [k, x] of Object.entries(v)) { out.add(`${p}.${k}`); keyPaths(x, `${p}.${k}`, out); }
  return out;
};
const keysOf = async (file: string) => keyPaths(await fixture(file));

for (const dir of recordings) describe(`recording ${dir}: structure against types.ts`, () => {
  let H: HRow[], S: SRow[], P: PRow[];
  beforeAll(async () => { H = await jsonl(dir, "harness.jsonl"); S = await jsonl(dir, "stream.jsonl"); P = await jsonl(dir, "prom.jsonl"); });

  test("every harness answer is a known route, with its status, and its body passes the guard", () => {
    expect(H.length).toBeGreaterThan(0);
    for (const r of H) {
      const route = routeOf(r);
      expect([r.method, r.path, route?.name !== undefined]).toEqual([r.method, r.path, true]);
      expect([route!.name, r.status, route!.status.includes(r.status)]).toEqual([route!.name, r.status, true]);
      expect([route!.name, r.path, route!.guard(r.body)]).toEqual([route!.name, r.path, true]);
    }
  });

  test("the recording keeps every route, both ended states, and the reset sequence", () => {
    const seen = new Set(H.map((r) => routeOf(r)?.name));
    for (const r of routes) expect([r.name, seen.has(r.name)]).toEqual([r.name, true]);
    const states = new Set(H.filter((r) => /^\/runs\/[^/]+$/.test(r.path)).map((r) => r.body.state));
    for (const s of ["running", "draining", "passed", "stopped"]) expect([s, states.has(s)]).toEqual([s, true]);
    const stacks = H.filter((r) => r.path === "/stack").map((r) => r.body as t.StackState);
    expect(stacks.some((s) => s.reset?.state === "running")).toBe(true);
    expect(stacks.some((s) => s.reset?.state === "done")).toBe(true);
    expect(stacks.some((s) => typeof s.current_run === "string") && stacks.some((s) => s.current_run === null)).toBe(true);
    expect(new Set(H.filter((r) => r.path.endsWith("/results")).map((r) => r.body.status.state)).has("stopped")).toBe(true);
  });

  test("no recorded body has a field the hand-written fixtures (aligned with types.ts) lack", async () => {
    const known = new Set<string>();
    for (const f of ["runs-id.json", "runs-id-ended.json", "runs-id-stop.json", "stack.json", "stack-resetting.json", "profiles.json", "runs.json", "runs.post.json"])
      for (const k of await keysOf(f)) known.add(k);
    for (const r of H) {
      if (r.path.endsWith("/results") || r.path.endsWith("/findings") || r.body === "") continue;
      for (const k of keyPaths(r.body)) expect([r.path, k, known.has(k.replace(/^\[\]/, "")) || known.has(k)]).toEqual([r.path, k, true]);
    }
  });

  test("results.json: every key is one the guard reads or one types.ts lists as ignored; the read parts have no extra fields", () => {
    const readTop = ["headline", "ledger_rows_end", "metrics", "params", "published_per_s"];
    for (const r of H.filter((x) => x.path.endsWith("/results"))) {
      const extra = Object.keys(r.body).filter((k) => !readTop.includes(k) && !t.RESULTS_IGNORED_KEYS.includes(k));
      expect([r.path, extra]).toEqual([r.path, []]);
      expect(Object.keys(r.body.params).sort()).toEqual(["accounts", "commands_per_day", "profile", "seed", "shape", "workers"]);
      expect(Object.keys(r.body.headline).sort()).toEqual(["accept_p99_ms", "ordinary_roll_s", "publish_p99_ms", "published_per_s_median", "published_per_s_p5"]);
      expect(Object.keys(r.body.metrics).sort()).toEqual(["on", "scrape_interval_s"]);
      expect(t.isStatus(r.body.status)).toBe(true);
      expect(t.isSnapshot(r.body.snapshot)).toBe(true);
      expect([r.path, r.body.error === null || typeof r.body.error === "string"]).toEqual([r.path, true]);
    }
  });

  test("a run that failed on an error says why in results.error; the others have null", () => {
    const errors = H.filter((x) => x.path.endsWith("/results")).map((r) => r.body.error);
    expect(errors.some((e) => typeof e === "string")).toBe(true);
    expect(errors.some((e) => e === null)).toBe(true);
  });

  test("every stream row is a valid snapshot or ended status; each run's stream ends with `ended` and has no extra fields", async () => {
    const known = await keysOf("runs-id-metrics.json");
    const byRun = new Map<string, SRow[]>();
    for (const r of S) byRun.set(r.run, [...(byRun.get(r.run) ?? []), r]);
    expect(byRun.size).toBeGreaterThanOrEqual(2);
    for (const [run, rows] of byRun) {
      expect(rows.at(-1)!.event).toBe("ended");
      expect(rows.filter((r) => r.event === "ended").length).toBe(1);
      let at = -Infinity;
      for (const r of rows) {
        if (r.event === "snapshot") {
          // the recorded keys, before the guard adds `queue.partitions_open` from the old `queue.parked`
          for (const k of keyPaths(r.data)) expect([k, known.has(k)]).toEqual([k, true]);
          expect([run, t.isSnapshot(r.data)]).toEqual([run, true]);
          const ts = t.epochSeconds(r.data.at);
          expect(ts).toBeGreaterThanOrEqual(at); at = ts;
        } else expect([run, t.isStatus(r.data), r.data.run_id]).toEqual([run, true, run]);
      }
    }
    expect(S.some((r) => r.event === "ended" && r.data.state === "stopped")).toBe(true);
  });

  test("prom: every answer is a successful vector, every recorded query is one the UI sends, and every UI query is recorded", () => {
    const norm = (q: string) => q.replace(/\[\d+s\]/g, "[Ns]");
    // a recording made before plan 11 holds the worker queries without `instance` (replay falls back to them)
    // the profiling queries (stages, consume) postdate this recording: sent by the UI, not recorded
    const rec = new Set(P.map((r) => norm(r.query)).filter((q) => !REMOVED_METRICS.some((m) => q.includes(m))));
    const ui = new Set(QUERIES.filter((q) => recorded(`${q.node}.${q.field}`)).map((q) => norm(buildQuery(q, { runStartedAtMs: 0, nowMs: 60_000 })))
      .map((q) => (rec.has(q) ? q : preContainersQuery(q))));
    expect([...rec].filter((q) => !ui.has(q))).toEqual([]);
    expect([...ui].filter((q) => !rec.has(q))).toEqual([]);
    for (const r of P) {
      expect(r.body.status).toBe("success");
      expect(r.body.data.resultType).toBe("vector");
      for (const s of r.body.data.result) expect([typeof s.metric, s.value.length, typeof s.value[1]]).toEqual(["object", 2, "string"]);
    }
  });
});

for (const dir of recordings) describe(`recording ${dir}: replayed through the UI server, client, stores and components`, () => {
  let ui: ReturnType<typeof startServer>, sse: Bun.Server<undefined>;
  let H: HRow[], S: SRow[];
  let harness: ReturnType<typeof createHarness>;
  const ended = (state: string) => H.filter((r) => /^\/runs\/[^/]+$/.test(r.path) && r.body.state === state).at(-1)!.body as t.Status;

  beforeAll(async () => {
    H = await jsonl(dir, "harness.jsonl"); S = await jsonl(dir, "stream.jsonl");
    ui = startServer({ port: 0, harnessUrl: "http://127.0.0.1:1", promUrl: "http://127.0.0.1:1", replayDir: join(root, dir) });
    harness = createHarness(`http://127.0.0.1:${ui.port}/harness`);
    // the metrics stream with no recorded spacing: each run's rows as one SSE body
    sse = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch(req) {
      const run = new URL(req.url).pathname.split("/")[2]!;
      const body = S.filter((r) => r.run === run).map((r) => `event: ${r.event}\ndata: ${JSON.stringify(r.data)}\n\n`).join("");
      return new Response(body, { headers: { "content-type": "text/event-stream" } });
    } });
  });
  afterAll(() => { ui.stop(true); sse.stop(true); });
  afterEach(() => { cleanup(); runStore.setState({ runId: null, status: null, snapshots: [], findings: [] }); promStore.getState().clear(); });

  test("the client reads every recorded route through the guards", async () => {
    expect((await harness.profiles()).map((p) => p.name)).toContain("smoke");
    expect((await harness.runs()).length).toBeGreaterThanOrEqual(2);
    expect((await harness.stack()).stack).toBe("deployed");
    const passed = ended("passed"), stopped = ended("stopped");
    expect((await harness.status(passed.run_id)).run_id).toBe(passed.run_id); // the replay clock has only just started: an early answer
    expect(await harness.findings(passed.run_id)).toEqual([]);
    expect((await harness.results(passed.run_id)).params.workers).toBeGreaterThan(0);
    expect((await harness.results(stopped.run_id)).ledger_rows_end).not.toBeUndefined();
    await harness.resetStack();
    expect(typeof (await harness.start("smoke"))).toBe("string");
    expect((await harness.stop(stopped.run_id)).run_id).toBe(stopped.run_id);
  });

  test("the run store follows the passed run's stream to its end", async () => {
    const run = ended("passed").run_id;
    const mine = S.filter((r) => r.run === run);
    const stream = (id: string, a: any, b: any, c?: any) =>
      createHarness(`http://127.0.0.1:${sse.port}`).stream(id, a, b, c);
    const store = createRunStore({ stream });
    store.getState().follow(run);
    await waitFor(() => expect(store.getState().streaming).toBe(false));
    const snaps = mine.filter((r) => r.event === "snapshot");
    expect(store.getState().error).toBeNull();
    expect(store.getState().status?.state).toBe("passed");
    expect(store.getState().snapshots.length).toBe(Math.min(snaps.length, 300));
    expect(store.getState().snapshots.at(-1)!.at).toBe(snaps.at(-1)!.data.at);
  });

  test("the live screen (diagram, KPIs, findings) renders the last snapshot with the recorded Prometheus answers", async () => {
    const run = ended("passed").run_id;
    const last = S.filter((r) => r.run === run && r.event === "snapshot").at(-1)!.data as t.Snapshot;
    const values = await poll(`http://127.0.0.1:${ui.port}/prom`, { runStartedAtMs: Date.parse("2026-12-09T19:52:55Z"), nowMs: Date.parse("2026-12-09T19:56:53Z") }, 5000);
    const answered = Object.entries(values).filter(([k]) => recorded(k));
    expect(answered.every(([, v]) => v !== null)).toBe(true);
    runStore.setState({ runId: run, status: ended("passed"), snapshots: [last], findings: [], streaming: false, error: null });
    promStore.getState().set(values);
    const d = render(<><Diagram /><Kpis /><Findings /></>);
    // the recording predates batch intake: no batch samples, so the batch nodes read "metrics off"
    expect(values["batch.busy"]).toBeNull();
    expect(within(d.getByRole("region", { name: "batch workers" })).getByText("batch-worker × —")).toBeTruthy();
    expect(within(d.getByRole("region", { name: "batch queue" })).getByText("metrics off")).toBeTruthy();
    expect(within(d.getByRole("region", { name: "KPI day" })).getByText(last.day!)).toBeTruthy();
    expect(within(d.getByRole("region", { name: "KPI p99 answer" })).getByText(/ms$/)).toBeTruthy();
  });

  test("the KPI tiles read complete seconds: published/s is non-zero mid-run although the newest bucket is partial", async () => {
    const run = ended("passed").run_id;
    const mid = S.filter((r) => r.run === run && r.event === "snapshot").map((r) => r.data as t.Snapshot).find((x) => x.at.startsWith("2026-12-09T19:53:09"))!;
    const ser = mid.throughput.published_per_s;
    expect(ser.at(-1)![1]).toBe(0); // the recorded newest bucket is partial
    runStore.setState({ runId: run, status: ended("passed"), snapshots: [mid], findings: [], streaming: false, error: null });
    const d = render(<Kpis />);
    // (276 + 276 + 0 + 433 + 395) / 5, the 5 seconds before the newest 2 buckets
    expect(within(d.getByRole("region", { name: "KPI published/s" })).getByText("276")).toBeTruthy();
    expect(within(d.getByRole("region", { name: "KPI decided/s" })).queryByText("—")).toBeNull();
  });

  test("the compare screen lists every recorded run under steady, and its capacity charts wait for staircase runs", async () => {
    const h = createHistoryStore({ runs: () => harness.runs(), results: (id) => harness.results(id) });
    await h.getState().loadRuns();
    const runs = h.getState().runs;
    for (const r of runs) if (t.isEnded(r.state)) await h.getState().loadResults(r.run_id);
    expect(Object.keys(h.getState().results).length).toBe(runs.filter((r) => t.isEnded(r.state)).length);
    historyStore.setState({ runs, results: h.getState().results, selected: [], metric: "published_per_s_median", filters: {} });
    const d = render(<Compare />);
    for (const r of runs) expect(d.getAllByText(r.run_id).length).toBeGreaterThan(0);
    // the recording is from before plan 13: no staircase run, so nothing for the capacity charts
    expect(d.getAllByText("no staircase runs yet").length).toBe(2);
    const steady = d.container.querySelector('tbody[aria-label="steady (before plan 13)"]')!;
    expect(steady.querySelectorAll("tr").length).toBe(runs.length + 1);
  });

  test("the start form offers the recorded profiles and shows the stack state", async () => {
    const store = createRunStore({ stream: () => ({ close() {}, closed: false, done: Promise.resolve() }) });
    const d = render(<StartForm api={harness} store={store} pollMs={50} />);
    for (const p of (await harness.profiles()).filter((p) => p.stack === "deployed")) await d.findByRole("button", { name: p.name });
  });
});
