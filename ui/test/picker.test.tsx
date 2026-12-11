import { afterEach, beforeEach, describe, expect, mock, test } from "bun:test";
import { act, cleanup, fireEvent, render, waitFor, within } from "@testing-library/react";
import type { Results, RunListItem, Status } from "../src/api/types";
import { createRunStore } from "../src/store/run";
import { createHistoryStore } from "../src/store/history";
import { RECENT, createRunsStore, recent, running } from "../src/store/runs";
import { RunPicker, fmtAge } from "../src/ui/picker/RunPicker";
import { RunReport } from "../src/ui/picker/RunReport";
import { Header } from "../src/ui/live/LiveRun";
import { fixture } from "./fixtures";

const item = (run_id: string, state: RunListItem["state"], started_at: string, profile = "staircase"): RunListItem => ({ run_id, profile, state, started_at });
const LIST: RunListItem[] = [
  item("old-1", "passed", "2026-12-10T08:00:00Z"),
  item("live-a", "running", "2026-12-11T09:00:00Z"),
  item("old-2", "failed", "2026-12-10T09:00:00Z", "smoke"),
  item("live-b", "draining", "2026-12-11T10:00:00Z"),
];

let status: Status, stairResults: Results;
let runStore: ReturnType<typeof createRunStore>;
let historyStore: ReturnType<typeof createHistoryStore>;
let list: RunListItem[];
let resultCalls: string[];
const mkRuns = () => createRunsStore({
  list: async () => list,
  status: async (id) => ({ ...status, run_id: id, state: "running", phase: "intake" }),
  results: (id) => { resultCalls.push(id); return historyStore.getState().loadResults(id); },
});

beforeEach(async () => {
  status = await fixture<Status>("runs-id.json");
  stairResults = await fixture<Results>("results-staircase.json");
  list = [...LIST];
  resultCalls = [];
  runStore = createRunStore({ stream: () => ({ close() {}, closed: false, done: Promise.resolve() }) });
  historyStore = createHistoryStore({ runs: async () => list, results: async (id) => { if (id === "old-2") throw new Error("HTTP 404"); return stairResults; } });
  history.replaceState(null, "", "/");
});
afterEach(cleanup);

describe("runs store", () => {
  test("running is the runs not ended, newest first; recent the 10 newest ended", () => {
    expect(running(LIST).map((r) => r.run_id)).toEqual(["live-b", "live-a"]);
    expect(recent(LIST).map((r) => r.run_id)).toEqual(["old-2", "old-1"]);
    const many = Array.from({ length: 15 }, (_, i) => item(`e${i}`, "passed", `2026-12-01T00:00:${String(i).padStart(2, "0")}Z`));
    expect(recent(many).length).toBe(RECENT);
    expect(recent(many)[0]!.run_id).toBe("e14");
  });
  test("refresh asks the status of each running run, and the results of the recent ones once; a failed load is not asked again", async () => {
    const runs = mkRuns();
    await runs.getState().refresh();
    expect(Object.keys(runs.getState().statuses).sort()).toEqual(["live-a", "live-b"]);
    await waitFor(() => expect(runs.getState().failed).toEqual({ "old-2": true }));
    await runs.getState().refresh();
    expect(resultCalls.filter((x) => x === "old-2").length).toBe(1);
  });
  test("a failing list is an error, not an empty list", async () => {
    const runs = createRunsStore({ list: async () => { throw new Error("HTTP 502"); }, status: async () => status, results: async () => stairResults });
    await runs.getState().refresh();
    expect(runs.getState().error).toBe("HTTP 502");
  });
});

describe("RunPicker", () => {
  const mount = async () => {
    const runs = mkRuns();
    const r = render(<RunPicker runs={runs} run={runStore} history={historyStore} pollMs={60_000} form={<div aria-label="the form" />} />);
    await r.findByRole("group", { name: "running" });
    await waitFor(() => expect(within(r.getByRole("group", { name: "running" })).getAllByLabelText(/^run /).length).toBe(2));
    return r;
  };
  test("lists the running runs with state and phase, and the recent ones with max sustained", async () => {
    const r = await mount();
    const run = within(r.getByRole("group", { name: "running" }));
    expect(run.getByLabelText("run live-b").textContent).toContain("running · intake");
    const rec = within(r.getByRole("group", { name: "recent" }));
    await waitFor(() => expect(rec.getByLabelText("run old-1").textContent).toContain("max ≥ 400/s"));
    expect(rec.getByLabelText("run old-2").textContent).not.toContain("max");
  });
  test("with nothing followed, the newest running run is followed and the URL names it", async () => {
    await mount();
    await waitFor(() => expect(runStore.getState().runId).toBe("live-b"));
    expect(location.search).toBe("?run=live-b");
  });
  test("Attach follows another running run; Open follows an ended one", async () => {
    const r = await mount();
    await waitFor(() => expect(runStore.getState().runId).toBe("live-b"));
    fireEvent.click(within(r.getByLabelText("run live-a")).getByRole("button", { name: "Attach" }));
    expect(runStore.getState().runId).toBe("live-a");
    expect(location.search).toBe("?run=live-a");
    fireEvent.click(within(r.getByLabelText("run old-1")).getByRole("button", { name: "Open" }));
    expect(runStore.getState().runId).toBe("old-1");
  });
  test("a followed run is not replaced by a run that appears", async () => {
    runStore.getState().follow("old-1");
    await mount();
    expect(runStore.getState().runId).toBe("old-1");
  });
  test("a run started after the followed run ended is followed; a run opened here is kept", async () => {
    const ended = { ...status, run_id: "old-1", state: "passed" as const, ended_at: "2026-12-11T08:00:00Z" };
    runStore.getState().follow("old-1");
    runStore.getState().ended(ended);
    await mount();
    await waitFor(() => expect(runStore.getState().runId).toBe("live-b"));
    // opened from Recent: stays, though live-b started after it ended
    cleanup();
    const r = render(<RunPicker runs={mkRuns()} run={runStore} history={historyStore} pollMs={60_000} form={<div />} />);
    await waitFor(() => expect(within(r.getAllByRole("group", { name: "recent" }).at(-1)!).getAllByLabelText(/^run /).length).toBe(2));
    fireEvent.click(within(within(r.getAllByRole("group", { name: "recent" }).at(-1)!).getByLabelText("run old-1")).getByRole("button", { name: "Open" }));
    act(() => runStore.getState().ended(ended));
    await new Promise((res) => setTimeout(res, 30));
    expect(runStore.getState().runId).toBe("old-1");
  });
  test("a run the page was opened on (?run=) is kept, though a run started after it ended", async () => {
    const ended = { ...status, run_id: "old-1", state: "passed" as const, ended_at: "2026-12-11T08:00:00Z" };
    runStore.getState().follow("old-1");
    runStore.getState().ended(ended);
    render(<RunPicker runs={mkRuns()} run={runStore} history={historyStore} pollMs={60_000} form={<div />} pinned="old-1" />);
    await new Promise((res) => setTimeout(res, 50));
    expect(runStore.getState().runId).toBe("old-1");
    expect(location.search).toBe("?run=old-1");
  });
  test("+ New run toggles the start form", async () => {
    const r = await mount();
    expect(r.queryByLabelText("the form")).toBeNull();
    fireEvent.click(r.getByRole("button", { name: /new run/i }));
    expect(r.getByLabelText("the form")).toBeTruthy();
    fireEvent.click(r.getByRole("button", { name: /new run/i }));
    expect(r.queryByLabelText("the form")).toBeNull();
  });
  test("fmtAge", () => {
    const now = Date.parse("2026-12-11T10:00:00Z");
    expect(fmtAge("2026-12-11T09:59:15Z", now)).toBe("45 s");
    expect(fmtAge("2026-12-11T09:48:00Z", now)).toBe("12 min");
    expect(fmtAge("2026-12-11T06:55:00Z", now)).toBe("3 h 5 min");
  });
});

describe("Header (plan 13)", () => {
  test("Stop shows for a running run and posts the stop; the criteria are live", async () => {
    const stop = mock(async () => ({ ...status, state: "draining" } as Status));
    // Header reads the app's run store: drive that one
    const { runStore: app } = await import("../src/store/run");
    act(() => app.setState({ runId: "r1", status: { ...status, state: "running", criteria: { correctness: "passed", liveness: "pending", performance: "not_set" } } }));
    const r = render(<Header api={{ stop }} />);
    const c = within(r.getByRole("group", { name: "criteria" }));
    expect(c.getByText(/correctness ✓ passed/)).toBeTruthy();
    expect(c.getByText(/liveness … pending/)).toBeTruthy();
    fireEvent.click(r.getByRole("button", { name: /stop/i }));
    await waitFor(() => expect(stop).toHaveBeenCalledWith("r1"));
    act(() => app.setState({ status: { ...status, state: "passed" } }));
    expect(r.queryByRole("button", { name: /stop/i })).toBeNull();
    act(() => app.setState({ runId: null, status: null }));
  });
});

describe("RunReport", () => {
  test("an ended staircase run shows its accounts, history, max sustained and knee", async () => {
    const r = render(<RunReport id="old-1" history={historyStore} />);
    expect((await r.findByLabelText("max sustained")).textContent).toBe("≥ 400/s");
    expect(r.getByLabelText("knee").textContent).toMatch(/^step 3 \(600\/s\): decided\/s fell below 95% of offered/);
    expect(r.getByLabelText("knee").textContent).not.toContain("host CPU");
    expect(r.getByText("1,000")).toBeTruthy();
  });
  test("results that fail to load say so", async () => {
    const r = render(<RunReport id="old-2" history={historyStore} />);
    expect((await r.findByRole("alert")).textContent).toMatch(/HTTP 404/);
  });
});
