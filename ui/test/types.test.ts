import { describe, expect, test } from "bun:test";
import * as t from "../src/api/types";
import { fixture } from "./fixtures";

// One entry per route of plan 10's table (and of asks 1-4): fixture file, guard.
const cases: Array<[string, string, (v: unknown) => boolean]> = [
  ["GET /profiles", "profiles.json", t.isProfiles],
  ["POST /runs (201)", "runs.post.json", t.isStartResponse],
  ["GET /stack", "stack.json", t.isStackState],
  ["POST /stack/reset (202)", "stack-reset.json", t.isStackState],
  ["GET /runs", "runs.json", t.isRunList],
  ["GET /runs/{id}", "runs-id.json", t.isStatus],
  ["GET /runs/{id} ended", "runs-id-ended.json", t.isStatus],
  ["POST /runs/{id}/stop (202)", "runs-id-stop.json", t.isStatus],
  ["GET /runs/{id}/metrics", "runs-id-metrics.json", t.isSnapshot],
  ["GET /runs/{id}/findings", "runs-id-findings.json", t.isFindings],
  ["GET /runs/{id}/results", "runs-id-results.json", t.isResults],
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
  "stack.json": [], "stack-reset.json": [],
  // plan 10 adds its own fields to results.json; only those 10b reads are required
  "runs-id-results.json": ["run_id", "state", "criteria"],
};

const passthrough: Record<string, string[]> = { "runs-id-results.json": ["run_id", "state", "criteria"] };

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
    r.params.shape = { closed: { c: "x" } };
    expect(t.isResults(r)).toBe(false);
  });
  test("the post request fixture is a valid StartRequest shape", async () => {
    const r = await fixture<any>("runs.post.request.json");
    expect(r.overrides.shape).toEqual({ closed: { c: 16 } });
  });
});

describe("the harness's real wire shapes", () => {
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
