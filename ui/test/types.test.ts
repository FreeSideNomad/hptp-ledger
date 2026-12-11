import { describe, expect, test } from "bun:test";
import * as t from "../src/api/types";
import { fixture } from "./fixtures";

// results.json fields the UI does not read (control.rs `finish`): accepted and ignored
const RESULTS_IGNORED = [...t.RESULTS_IGNORED_KEYS];

// One entry per route of plan 10's table (and of asks 1-4): fixture file, guard.
const cases: Array<[string, string, (v: unknown) => boolean]> = [
  ["GET /profiles", "profiles.json", t.isProfiles],
  ["POST /runs (201)", "runs.post.json", t.isStartResponse],
  ["GET /stack", "stack.json", t.isStackState],
  ["GET /stack during a reset's first step", "stack-resetting.json", t.isStackState],
  ["GET /runs", "runs.json", t.isRunList],
  ["GET /runs/{id}", "runs-id.json", t.isStatus],
  ["GET /runs/{id} ended", "runs-id-ended.json", t.isStatus],
  ["POST /runs/{id}/stop (202)", "runs-id-stop.json", t.isStatus],
  ["GET /runs/{id}/metrics", "runs-id-metrics.json", t.isSnapshot],
  ["GET /runs/{id}/metrics before any sample", "runs-id-metrics-early.json", t.isSnapshot],
  ["GET /runs/{id}/findings", "runs-id-findings.json", t.isFindings],
  ["GET /runs/{id}/results", "runs-id-results.json", t.isResults],
  ["GET /runs/{id}/results of a staircase run", "results-staircase.json", t.isResults],
  ["error body", "error.json", t.isApiError],
];

const clone = <T,>(v: T): T => JSON.parse(JSON.stringify(v));
// first element for arrays, so a removed field is a field of an item
const target = (v: any) => (Array.isArray(v) ? v[0] : v);

// For each fixture: every top-level field removed in turn must be rejected
// (unless the field is optional in the contract), and a wrong type must be rejected.
const optional: Record<string, string[]> = {
  "profiles.json": [], "runs-id.json": ["day", "phase", "ended_at"],
  "runs-id-ended.json": ["ended_at", "day", "phase"], "runs-id-stop.json": ["day", "phase", "ended_at"],
  "runs.json": ["ended_at"], "runs-id-findings.json": ["transit", "day", "account"],
  "stack.json": [], "stack-resetting.json": [], "error.json": ["run_id"],
  // results.json carries more than the UI reads; only the fields it reads are required
  "runs-id-results.json": RESULTS_IGNORED,
  // plan 13's keys are optional (older results lack them)
  "results-staircase.json": [...RESULTS_IGNORED, "ledger_rows_start", "staircase"],
};

const passthrough: Record<string, string[]> = { "runs-id-results.json": RESULTS_IGNORED, "results-staircase.json": RESULTS_IGNORED };

describe("guards accept the fixtures", () => {
  for (const [route, file, guard] of cases) {
    test(route, async () => expect(guard(await fixture(file))).toBe(true));
  }
});

describe("guards reject a field removed or of the wrong type", () => {
  for (const [route, file, guard] of cases) {
    test(route, async () => {
      const base = await fixture<any>(file);
      const keys = Object.keys(target(base));
      expect(keys.length).toBeGreaterThan(0);
      for (const key of keys) {
        const mustReject = !(optional[file] ?? []).includes(key);
        const removed = clone(base);
        delete target(removed)[key];
        if (mustReject) expect([route, key, guard(removed)]).toEqual([route, key, false]);
        const wrong = clone(base);
        target(wrong)[key] = { not: "right" };
        if (!(passthrough[file] ?? []).includes(key)) expect([route, key, "wrong-type", guard(wrong)]).toEqual([route, key, "wrong-type", false]);
      }
    });
  }
  test("not an object", () => {
    for (const [, , guard] of cases) { expect(guard(null)).toBe(false); expect(guard(7)).toBe(false); }
  });
  test("nested: a snapshot with a missing percentile, a bad state, a bad shape", async () => {
    const s = await fixture<any>("runs-id-metrics.json");
    delete s.latency_ms.accept.p99;
    expect(t.isSnapshot(s)).toBe(false);
    const st = await fixture<any>("runs-id.json");
    st.state = "exploded";
    expect(t.isStatus(st)).toBe(false);
    const r = await fixture<any>("runs-id-results.json");
    // a shape is any single-key object whose value is an object (one the UI does not know is shown as JSON)
    for (const bad of [{ closed: 5 }, { a: {}, b: {} }, {}]) {
      r.params.shape = bad;
      expect(t.isResults(r)).toBe(false);
    }
  });
  test("an unknown load shape (batch intake's, later) is accepted and shown as JSON", async () => {
    const r = await fixture<any>("runs-id-results.json");
    r.params.shape = { batch: { size: 100 } };
    expect(t.isResults(r)).toBe(true);
    expect(t.shapeText(r.params.shape)).toBe('{"batch":{"size":100}}');
  });
  test("a staircase: its plan, a bad step, and the snapshot's staircase", async () => {
    const r = await fixture<any>("results-staircase.json");
    expect(t.stairOf(r.params.shape)?.steps).toBe(4);
    expect(t.shapeText(r.params.shape)).toBe("stair 200→800 ×4");
    expect(t.shapeText({ closed: { c: 256 } })).toBe("closed 256");
    const bad = clone(r);
    bad.staircase.steps[1].complete = "yes";
    expect(t.isResults(bad)).toBe(false);
    const nullKnee = clone(r);
    nullKnee.staircase.knee = null;
    expect(t.isResults(nullKnee)).toBe(true);
    const s = await fixture<any>("runs-id-metrics.json");
    s.staircase = r.staircase;
    expect(t.isSnapshot(s)).toBe(true);
    s.staircase = { plan: 1 };
    expect(t.isSnapshot(s)).toBe(false);
  });
  test("a profile may carry its load, faults and history days (plan 13)", () => {
    const p = { name: "staircase", path: "p", stack: "deployed", accounts: 10000, first_day: "2026-12-31", last_day: "2027-01-03",
      load: { staircase: { start: 500, step: 500, steps: 8, step_secs: 30, warmup_secs: 10, history_c: 256 } },
      commands_per_day: 0, faults: "none", history_days: 1 };
    expect(t.isProfile(p)).toBe(true);
    expect(t.isProfile({ ...p, history_days: "1" })).toBe(false);
  });
  test("the post request fixture is a valid StartRequest shape", async () => {
    const r = await fixture<any>("runs.post.request.json");
    expect(r.overrides.shape).toEqual({ closed: { c: 16 } });
  });
});

describe("the harness's real wire shapes", () => {
  test("a snapshot's queue: partitions_open, or the old name parked, both read as partitions_open", async () => {
    const r = await fixture<any>("runs-id-results.json");
    const old = clone(r.snapshot), now = clone(r.snapshot);
    old.queue = { depth: 3, parked: 1 };
    now.queue = { depth: 3, partitions_open: 1 };
    for (const s of [old, now]) {
      expect(t.isSnapshot(s)).toBe(true);
      expect(s.queue.partitions_open).toBe(1);
      expect(s.queue.depth).toBe(3);
    }
    const r2 = clone(r);
    r2.snapshot.queue = { depth: 3, parked: 1 };
    expect(t.isResults(r2)).toBe(true);
    expect(t.isSnapshot(r2.snapshot) && r2.snapshot.queue.partitions_open).toBe(1);
    for (const bad of [{ depth: 3 }, { depth: 3, partitions_open: "1" }, { depth: 3, parked: "1" }, { partitions_open: 1 }]) {
      expect([bad, t.isSnapshot({ ...clone(r.snapshot), queue: bad })]).toEqual([bad, false]);
    }
  });
  test("a finding's transit and account are numbers (Rust i32 and i64), and a string is rejected", () => {
    expect(t.isFinding({ check: "V3", transit: 1, account: 7, day: "2026-01-02", detail: "d", expected: false })).toBe(true);
    expect(t.isFinding({ check: "V3", transit: "T1", detail: "d", expected: false })).toBe(false);
    expect(t.isFinding({ check: "V3", account: "acct-7", detail: "d", expected: false })).toBe(false);
  });
  test("a snapshot's roll_s transit is a number", async () => {
    const s = await fixture<any>("runs-id-metrics.json");
    expect(typeof s.roll_s[0].transit).toBe("number");
    expect(t.isSnapshot(s)).toBe(true);
    s.roll_s[0].transit = "T1";
    expect(t.isSnapshot(s)).toBe(false);
  });
  test("a status with a phase name the UI does not know is still a status", async () => {
    const st = await fixture<any>("runs-id.json");
    st.phase = "new_phase";
    expect(t.isStatus(st)).toBe(true);
  });
  test("a results headline field may be null", async () => {
    const r = await fixture<any>("runs-id-results.json");
    r.headline.ordinary_roll_s = null;
    expect(t.isResults(r)).toBe(true);
    r.headline.accept_p99_ms = "x";
    expect(t.isResults(r)).toBe(false);
  });
});

// Shapes as plan 10 (hptp-ledger 373237f) serializes them: jiff Timestamp as an RFC 3339 string,
// Option fields without skip_serializing_if as null, with it as absent.
describe("plan 10's serialization (373237f)", () => {
  test("Snapshot.at is an RFC 3339 string; a number is rejected", async () => {
    const s = await fixture<any>("runs-id-metrics.json");
    expect(typeof s.at).toBe("string");
    expect(t.isSnapshot(s)).toBe(true);
    s.at = 1796811712;
    expect(t.isSnapshot(s)).toBe(false);
  });
  test("Snapshot day, phase, queue and lag are null before they are known", async () => {
    const s = await fixture<any>("runs-id-metrics-early.json");
    expect([s.day, s.queue.depth, s.lag.gl]).toEqual([null, null, null]);
    expect(t.isSnapshot(s)).toBe(true);
    s.phase = null;
    expect(t.isSnapshot(s)).toBe(true);
    for (const k of ["day", "phase"]) { const x = JSON.parse(JSON.stringify(s)); delete x[k]; expect([k, t.isSnapshot(x)]).toEqual([k, false]); }
  });
  test("an ended Status has no phase (Run::end clears it)", async () => {
    const st = await fixture<any>("runs-id-ended.json");
    expect("phase" in st).toBe(false);
    expect(t.isStatus(st)).toBe(true);
  });
  test("results.json as finish() writes it: ledger_rows_end may be null; status is the run's Status", async () => {
    const r = await fixture<any>("runs-id-results.json");
    expect(t.isResults(r)).toBe(true);
    expect(t.isStatus(r.status)).toBe(true);
    expect(t.isSnapshot(r.snapshot)).toBe(true);
    expect("state" in r).toBe(false);
    r.ledger_rows_end = null;
    expect(t.isResults(r)).toBe(true);
  });
  test("epochSeconds: the whole Unix second of a jiff RFC 3339 timestamp (micro- or nanoseconds)", () => {
    expect(t.epochSeconds("2026-12-09T10:21:52.418093Z")).toBe(1796811712);
    expect(t.epochSeconds("2026-12-09T10:21:52.123456789Z")).toBe(1796811712);
    expect(t.epochSeconds("2026-12-09T10:21:52Z")).toBe(1796811712);
    expect(Number.isNaN(t.epochSeconds("nope"))).toBe(true);
  });
});

describe("plan 10's review fixes (3c7bfe5)", () => {
  test("GET /stack carries current_run: an id or null", async () => {
    const st = await fixture<any>("stack.json");
    expect(st.current_run).toBeNull();
    st.current_run = "20261209T101500Z-smoke";
    expect(t.isStackState(st)).toBe(true);
    st.current_run = 7;
    expect(t.isStackState(st)).toBe(false);
  });
  test("a run_active error carries run_id; other errors have none", async () => {
    const e = await fixture<any>("error.json");
    expect([e.error, e.run_id]).toEqual(["run_active", "20261209T101500Z-smoke"]);
    expect(t.isApiError(e)).toBe(true);
    expect(t.isApiError({ error: "reset_active", message: "a stack reset is running" })).toBe(true);
    expect(t.isApiError({ ...e, run_id: 7 })).toBe(false);
  });
  test("results.json figures carry negative_publish_latencies and notes, accepted", async () => {
    const r = await fixture<any>("runs-id-results.json");
    expect([typeof r.figures.negative_publish_latencies, Array.isArray(r.figures.notes)]).toEqual(["number", true]);
    expect(t.isResults(r)).toBe(true);
  });
});

describe("plan 11's worker containers (1a25318)", () => {
  test("results params with worker_containers and workers_total are accepted and read as written", async () => {
    const r = await fixture<any>("runs-id-results.json");
    r.params.workers = 4; r.params.worker_containers = 4; r.params.workers_total = 16;
    expect(t.isResults(r)).toBe(true);
    expect(t.workerShape(r.params)).toEqual({ containers: 4, total: 16 });
  });
  test("results params without them (an older or a local run) are accepted as one container, workers in all", async () => {
    const r = await fixture<any>("runs-id-results.json");
    delete r.params.worker_containers; delete r.params.workers_total;
    r.params.workers = 8;
    expect(t.isResults(r)).toBe(true);
    expect(t.workerShape(r.params)).toEqual({ containers: 1, total: 8 });
  });
  test("a wrong type for either is rejected", async () => {
    for (const k of ["worker_containers", "workers_total"]) {
      const r = await fixture<any>("runs-id-results.json");
      r.params[k] = "4";
      expect([k, t.isResults(r)]).toEqual([k, false]);
    }
  });
  test("the most workers in all is the harness's MAX_WORKERS_TOTAL", () => expect(t.MAX_WORKERS_TOTAL).toBe(128));
});
