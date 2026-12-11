import { afterEach, beforeEach, describe, expect, mock, test } from "bun:test";
import { cleanup, fireEvent, render, screen } from "@testing-library/react";
import type { Results, RunListItem } from "../src/api/types";
import { historyStore } from "../src/store/history";
import { capacityMetric, slowStair, stairKey, volumeGroup, volumeLabel } from "../src/ui/history/groups";
import { fixture } from "./fixtures";

const uplotCalls: unknown[] = [];
mock.module("uplot", () => ({ default: class { constructor(o: unknown, d: unknown) { uplotCalls.push([o, d]); } setData() {} setSize() {} destroy() {} } }));
const { Compare } = await import("../src/ui/history/History");

let base: Results;
beforeEach(async () => {
  base = await fixture<Results>("results-staircase.json");
  uplotCalls.length = 0;
  historyStore.setState({ runs: [], results: {}, selected: [], metric: "published_per_s_median", filters: {} });
});
afterEach(cleanup);

/** A staircase run's results with its accounts, history, rows at the stair, max sustained, step-0 probe and plan step changed. */
function mk(o: { accounts?: number; history?: number; rows?: number; max?: number; probe?: number; step?: number; profile?: string } = {}): Results {
  const st = structuredClone(base.staircase!);
  if (o.max !== undefined) st.max_sustained_per_s = o.max;
  if (o.probe !== undefined) st.steps[0]!.cpu_probe_p50_us = o.probe;
  if (o.step !== undefined) st.plan = { ...st.plan, step: o.step };
  return {
    ...base,
    params: { ...base.params, profile: o.profile ?? "staircase", accounts: o.accounts ?? 1000, history_commands_per_account: o.history ?? 0, shape: { staircase: st.plan } },
    ledger_rows_start: o.rows ?? 21000,
    staircase: st,
  };
}
const item = (id: string, state: RunListItem["state"] = "passed"): RunListItem => ({ run_id: id, profile: "staircase", state, started_at: `2026-12-11T10:00:0${id.length % 10}Z` });
const show = (rs: Record<string, Results>, states: Record<string, RunListItem["state"]> = {}) => {
  historyStore.setState({ runs: Object.keys(rs).map((id) => item(id, states[id])), results: rs });
  return render(<Compare />);
};
const fig = (c: HTMLElement, title: string) => c.querySelector<HTMLElement>(`figure[aria-label="${title}"]`)!;

describe("groups (plan 13)", () => {
  test("stairKey: another profile (local or deployed) or another step size is another line; accounts and history are not", () => {
    expect(stairKey(mk({ accounts: 1000 }))).toBe(stairKey(mk({ accounts: 10_000, history: 50 })));
    expect(stairKey(mk())).not.toBe(stairKey(mk({ profile: "staircase-local" })));
    expect(stairKey(mk())).not.toBe(stairKey(mk({ step: 300 })));
  });
  test("volume group and label", () => {
    expect(volumeGroup(mk({ accounts: 10_000, history: 50 }))).toBe("10000|50");
    expect(volumeLabel(mk({ accounts: 10_000, history: 50 }))).toBe("10.0k acc · history 50/acc");
  });
  test("capacity metrics: max sustained (a lower bound), its step's p99, p50 of the first step", () => {
    const r = mk();
    expect(capacityMetric(r, "max_sustained")).toBe(400);
    expect(capacityMetric(r, "p99_at_max")).toBe(9.5); // max sustained 400/s is step 1: its p99
    expect(capacityMetric(r, "p50_first")).toBe(r.staircase!.steps[0]!.latency_ms.p50);
    // no knee, every step clean: the last step is the lower bound
    expect(capacityMetric({ ...r, staircase: { ...r.staircase!, knee: null, max_sustained_per_s: 800 } }, "p99_at_max")).toBe(120);
    // no knee because the search stopped early (an unassessed step): max sustained and its p99 are unknown
    expect(capacityMetric({ ...r, staircase: { ...r.staircase!, knee: null, max_sustained_per_s: null, assessed_steps: 2 } }, "p99_at_max")).toBeNull();
  });
  test("slowStair compares the step-0 probe among runs with the same start rate", () => {
    const slow = slowStair({ a: mk({ probe: 100 }), b: mk({ probe: 120 }), c: mk({ probe: 110 }) });
    expect([...slow]).toEqual(["b"]);
  });
});

describe("Compare", () => {
  test("two runs at one account count: the accounts chart says why it is empty", () => {
    const { container } = show({ a: mk(), b: mk({ history: 50, rows: 71000 }) });
    expect(fig(container, "Capacity vs accounts").textContent).toContain("every staircase run so far has 1,000 accounts");
    expect(fig(container, "Capacity vs accounts").querySelector("svg")).toBeNull();
    expect(fig(container, "Capacity vs history").querySelectorAll("circle").length).toBe(2);
  });
  test("runs at 1k and 10k accounts make one line of two points", () => {
    const { container } = show({ a: mk({ accounts: 1000, max: 400 }), b: mk({ accounts: 10_000, max: 300 }) });
    const f = fig(container, "Capacity vs accounts");
    expect(f.querySelectorAll(".series").length).toBe(1);
    expect([...f.querySelectorAll("circle")].map((c) => Number(c.getAttribute("data-y")))).toEqual([400, 300]);
    expect(f.textContent).toContain("history 0/acc");
  });
  test("a slow run is left out until 'show slow runs' is on", () => {
    const { container } = show({ a: mk({ accounts: 1000, probe: 100 }), b: mk({ accounts: 10_000, probe: 100 }), c: mk({ accounts: 100_000, probe: 200 }) });
    const n = () => fig(container, "Capacity vs accounts").querySelectorAll("circle").length;
    expect(n()).toBe(2);
    fireEvent.click(screen.getByRole("button", { name: /show slow runs/ }));
    expect(n()).toBe(3);
  });
  test("a run that did not pass is not charted, and the table says so", () => {
    const { container } = show({ a: mk({ accounts: 1000 }), b: mk({ accounts: 10_000 }), c: mk({ accounts: 100_000 }) }, { c: "failed" });
    expect(fig(container, "Capacity vs accounts").querySelectorAll("circle").length).toBe(2);
    expect(screen.getByText(/not passed: not charted/)).toBeTruthy();
  });
  test("the table is in sections by data volume, runs before plan 13 last", () => {
    const steady = { ...base, staircase: null, params: { ...base.params, shape: { closed: { c: 16 } } } } as Results;
    const { container } = show({ old: steady, a: mk({ accounts: 1000 }), b: mk({ accounts: 10_000, history: 50 }) });
    expect([...container.querySelectorAll("tbody")].map((t) => t.getAttribute("aria-label")))
      .toEqual(["1,000 acc · history 0/acc", "10.0k acc · history 50/acc", "steady (before plan 13)"]);
  });
  test("an empty chart says why: no run, none passed, or none with the metric", () => {
    const unknown = mk(); unknown.staircase = { ...unknown.staircase!, knee: null, max_sustained_per_s: null, assessed_steps: 1 };
    const r = show({ a: unknown });
    expect(r.getAllByText(/no passed staircase run has a max sustained decided\/s \(lower bound\) yet: no step of theirs tracked cleanly/).length).toBe(2);
    cleanup();
    show({ a: mk() }, { a: "failed" });
    expect(screen.getAllByText(/no passed staircase run on a comparable machine yet/).length).toBe(2);
  });
  test("the scatters against workers and against data volume are gone", () => {
    show({ a: mk() });
    expect(screen.queryByText(/against workers/)).toBeNull();
    expect(screen.queryByText(/against data volume/)).toBeNull();
  });
  test("a dot selects its run; the selected staircase runs' curves and the overlay draw", () => {
    const { container } = show({ a: mk({ accounts: 1000 }), b: mk({ accounts: 10_000 }) });
    expect(screen.getByText(/select staircase runs/)).toBeTruthy();
    fireEvent.click(fig(container, "Capacity vs accounts").querySelectorAll("circle")[0]!);
    expect(historyStore.getState().selected).toEqual(["a"]);
    expect(container.querySelector('section[aria-label="Curves"] figure[aria-label="Throughput vs offered load"]')).toBeTruthy();
    expect(uplotCalls.length).toBeGreaterThan(0);
  });
});
