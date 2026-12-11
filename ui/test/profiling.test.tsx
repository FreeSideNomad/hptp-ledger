import { afterEach, beforeEach, describe, expect, mock, spyOn, test } from "bun:test";
import { cleanup, render, within, waitFor } from "@testing-library/react";
import { runStore } from "../src/store/run";
import { promStore } from "../src/store/prom";
import { QUERIES, buildQuery } from "../src/prom/queries";
import type { ProfileReport, Results, Snapshot } from "../src/api/types";
import { isProfileReport, isSnapshot } from "../src/api/types";
import { harness } from "../src/api/harness";
import { baseSnapshot, baseStatus, promOff, promOn } from "./liveFixtures";
import { fixture } from "./fixtures";
import { Diagram } from "../src/ui/live/Diagram";
import { Stages, stageBars } from "../src/ui/live/Stages";
import { DbWaits, waitsByRole } from "../src/ui/live/DbWaits";
import { Profile, ProfileView } from "../src/ui/profile/Profile";
import { comparableKey, groupLabel, metricDef } from "../src/ui/history/groups";
import { createHistoryStore } from "../src/store/history";

const ctx = { runStartedAtMs: 0, nowMs: 60_000 };
const q = (k: string) => buildQuery(QUERIES.find((x) => `${x.node}.${x.field}` === k)!, ctx);

beforeEach(async () => {
  runStore.setState({ runId: "r1", status: await baseStatus(), snapshots: [await baseSnapshot()], findings: [], streaming: true, error: null });
  promStore.getState().set(promOn());
});
afterEach(() => { cleanup(); mock.restore(); runStore.setState({ runId: null, status: null, snapshots: [], findings: [] }); promStore.getState().clear(); });

describe("the stage and consume queries", () => {
  test("stage shares are rates of the _sum over 30 s, p99s are histogram quantiles, per role", () => {
    expect(q("stages.api")).toBe("sum by (stage) (rate(hptp_api_stage_seconds_sum[30s]))");
    expect(q("stages.api_p99")).toBe("histogram_quantile(0.99, sum by (stage, le) (rate(hptp_api_stage_seconds_bucket[30s])))");
    expect(q("stages.worker_inner")).toBe('sum by (instance, stage) (rate(hptp_worker_stage_seconds_sum{worker=""}[30s]))');
    for (const c of ["gl", "readstore", "archiver"]) {
      expect(q(`stages.${c}`)).toBe(`sum by (stage) (rate(hptp_${c}_stage_seconds_sum[30s]))`);
      expect(q(`stages.${c}_p99`)).toContain(`hptp_${c}_stage_seconds_bucket`);
    }
  });
  test("the consume rate of each stream consumer is its events_total rate; recon consumes no stream", () => {
    for (const c of ["gl", "readstore", "archiver"]) expect(q(`consume.${c}`)).toBe(`sum(rate(hptp_${c}_events_total[10s]))`);
    const keys = QUERIES.map((x) => `${x.node}.${x.field}`);
    expect(keys).not.toContain("consume.recon");
    expect(keys).not.toContain("stages.recon");
    expect(q("recon.days_pending")).toBe("max(hptp_recon_days_pending)");
  });
});

describe("Stages", () => {
  const bar = (id: string) => stageBars(promOn()).find((b) => b.id === id)!;
  test("a batch-worker container's bar is its posting steps only, labelled by instance", () => {
    const b = bar("batch-worker 10.0.0.5:9100");
    expect(b.segments.map((s) => s.stage)).toEqual(["begin", "lock_account", "commit"]);
    expect(b.segments.find((s) => s.stage === "lock_account")!.share).toBeCloseTo(0.8 / 1.6, 5); // of the steps' sum
    expect(b.segments.find((s) => s.stage === "lock_account")!.p99).toBe(0.09);
    expect(b.nested).toEqual([]);
    for (const old of ["read", "handle", "ack", "tsq_unread", "read_empty", "idle", "reconnect"])
      expect(b.segments.some((s) => s.stage === old)).toBe(false);
    expect(stageBars(promOn()).some((x) => x.id.startsWith("workers "))).toBe(false);
  });
  test("an instance with posting steps but no batch groups (an api replica's direct path) is not called a batch-worker", () => {
    const v = promOn();
    v["stages.worker_inner"] = [...v["stages.worker_inner"]!, { labels: { instance: "10.0.0.7:9100", stage: "lock_account" }, value: 0.3 }];
    const ids = stageBars(v).map((b) => b.id);
    expect(ids).toContain("batch-worker 10.0.0.5:9100");
    expect(ids).toContain("posting steps 10.0.0.7:9100");
    expect(ids).not.toContain("batch-worker 10.0.0.7:9100");
  });
  test("the api stacks prepare, execute, send and the rest of request", () => {
    const b = bar("api");
    expect(b.segments.map((s) => s.stage)).toEqual(["prepare", "execute", "send", "rest of request"]);
    expect(b.segments.map((s) => s.share)).toEqual([0.2, 0.3, 0.25, 0.25]);
    expect(b.segments[0]!.p99).toBe(0.02);
  });
  test("each consumer stacks its own top-level stages", () => {
    expect(bar("GL").segments.map((s) => s.stage)).toEqual(["wait", "gather", "apply", "store", "commit", "write_days"]);
    // the batched loop; `repair` made no sample, and `write`'s collections add up
    expect(bar("read store").segments.map((s) => s.stage)).toEqual(["wait", "gather", "load", "apply", "write", "store_offset"]);
    expect(bar("read store").segments.find((s) => s.stage === "write")!.share).toBeCloseTo(0.5, 5);
    expect(bar("read store").segments.find((s) => s.stage === "write")!.p99).toBe(0.004);
    expect(bar("archiver").segments.map((s) => s.stage)).toEqual(["batch_open", "put", "commit"]);
  });
  test("recon reads no stream: no recon bar and no recon reader bar", () => {
    const ids = stageBars(promOn()).map((b) => b.id);
    expect(ids).not.toContain("recon");
    expect(ids).not.toContain("recon reader");
  });
  test("it renders a bar and a nested list per role, and says metrics off when nothing answers", () => {
    const { getByRole, queryByRole, rerender } = render(<Stages />);
    const w = within(getByRole("group", { name: "stages batch-worker 10.0.0.5:9100" }));
    expect(w.getAllByRole("listitem", { name: /^stacked / }).length).toBe(3);
    expect(w.getByText("lock_account")).toBeTruthy();
    expect(w.queryByText("handle")).toBeNull();
    expect(w.queryByRole("list", { name: "nested" })).toBeNull();
    expect(within(getByRole("group", { name: "stages api" })).getByText("prepare")).toBeTruthy();
    promStore.getState().set(promOff());
    rerender(<Stages />);
    expect(queryByRole("group", { name: "stages api" })).toBeNull();
    expect(getByRole("status").textContent).toContain("metrics off");
  });
});

describe("DbWaits", () => {
  const snap = async (waits: Snapshot["db_waits"]): Promise<Snapshot> => ({ ...(await baseSnapshot()), db_waits: waits });
  const waits = [
    { name: "worker-abc-1", state: "active", wait_event_type: null, wait_event: null, share: 0.5 },
    { name: "worker-abc-1", state: "active", wait_event_type: "Lock", wait_event: "transactionid", share: 0.5 },
    { name: "worker-abc-2", state: "active", wait_event_type: null, wait_event: null, share: 1 },
    { name: "api-def-0", state: "idle in transaction", wait_event_type: null, wait_event: null, share: 1 },
  ];
  test("groups by role and averages each key over the role's names", () => {
    const g = waitsByRole(waits);
    expect(g.map((x) => x.role)).toEqual(["api", "worker"]);
    const w = g.find((x) => x.role === "worker")!;
    expect(w.rows[0]).toMatchObject({ label: "active · on CPU", share: 0.75 });
    expect(w.rows[1]).toMatchObject({ label: "active · Lock/transactionid", share: 0.25 });
  });
  test("renders the snapshot's shares", async () => {
    runStore.setState({ snapshots: [await snap(waits)] });
    const { getByRole } = render(<DbWaits />);
    const w = within(getByRole("group", { name: "db waits worker" }));
    expect(w.getByText("75%")).toBeTruthy();
    expect(w.getByText("active · Lock/transactionid")).toBeTruthy();
    expect(within(getByRole("group", { name: "db waits api" })).getByText("idle in transaction")).toBeTruthy();
  });
  test("says off outside a window, when empty or absent", async () => {
    for (const w of [[], undefined]) {
      cleanup();
      runStore.setState({ snapshots: [await snap(w)] });
      const { getByRole, queryByRole } = render(<DbWaits />);
      expect(getByRole("status").textContent).toContain("off");
      expect(queryByRole("group")).toBeNull();
    }
  });
  test("the recorded snapshot without db_waits and one with it both pass the guard", async () => {
    expect(isSnapshot(await baseSnapshot())).toBe(true);
    expect(isSnapshot(await snap(waits))).toBe(true);
    expect(isSnapshot({ ...(await baseSnapshot()), db_waits: [{ name: 1 }] })).toBe(false);
  });
});

describe("consumer rates on the diagram", () => {
  test("each consumer node shows its consume rate beside its lag; metrics off shows a dash", () => {
    const { getByRole } = render(<Diagram />);
    expect(within(getByRole("region", { name: "archiver" })).getByText("410/s")).toBeTruthy();
    expect(within(getByRole("region", { name: "GL" })).getByText("820/s")).toBeTruthy();
    expect(within(getByRole("region", { name: "read store" })).getByText("1,234/s")).toBeTruthy();
    // reconciliation queries the stores: its days pending, not a consume rate
    const recon = within(getByRole("region", { name: "reconciliation" }));
    expect(recon.getByText("days pending")).toBeTruthy();
    expect(recon.getByText("2")).toBeTruthy();
    expect(recon.queryByText("consume")).toBeNull();
    cleanup();
    promStore.getState().set(promOff());
    const off = render(<Diagram />);
    expect(within(off.getByRole("region", { name: "GL" })).getAllByText("consume").length).toBe(1);
  });
});

describe("Profile", () => {
  const report = () => fixture<ProfileReport>("profile.json");
  const sections = ["Window and settings", "Summary", "Checks", "Posting steps by process", "Worker round trips", "Api", "Event legs", "Drain",
    "Consumers", "Read store over the run", "Database waits", "Top statements", "Slow plans", "Containers", "Flame graphs", "Harness", "Notes"];
  test("the fixture is what the guard accepts", async () => expect(isProfileReport(await report())).toBe(true));
  test("every section of the fixture profile.json is rendered", async () => {
    const { getByRole } = render(<ProfileView report={await report()} />);
    for (const s of sections) expect(getByRole("region", { name: s }), s).toBeTruthy();
  });
  test("it shows the fixture's figures", async () => {
    const r = await report();
    const { getByRole } = render(<ProfileView report={r} />);
    expect(within(getByRole("region", { name: "Window and settings" })).getByText(/api_replicas/)).toBeTruthy();
    const w = within(getByRole("region", { name: "Posting steps by process" }));
    expect(w.getByText(/10\.0\.0\.5:9100 \(abc123\) · 1,000 postings, 102 s in posting steps/)).toBeTruthy();
    expect(w.getAllByText("lock_account").length).toBeGreaterThan(0);
    expect(w.getByText("39.2%")).toBeTruthy(); // lock_account's share of the steps' sum
    expect(w.queryByText("read")).toBeNull();
    expect(within(getByRole("region", { name: "Summary" })).getByText(/accept → applied 230.00 ms/)).toBeTruthy();
    expect(within(getByRole("region", { name: "Slow plans" })).getByText(/Function Scan on read_grouped_head/)).toBeTruthy();
    expect(within(getByRole("region", { name: "Flame graphs" })).getByText(/flame-api-def456.svg/)).toBeTruthy();
    expect(within(getByRole("region", { name: "Checks" })).getByText(/off by more than 2\.00% \(1% \+ 1 s scrape \/ 100 s window\)/)).toBeTruthy();
  });
  test("the flame graphs and auto_explain.log are links to the run's files; the plans stay in the page (final review B, I5)", async () => {
    const r = await report();
    const { getByRole } = render(<ProfileView report={r} />);
    const flame = within(getByRole("region", { name: "Flame graphs" })).getByRole("link", { name: /flame-api-def456.svg/ });
    expect(flame.getAttribute("href")).toBe(`/harness/runs/${r.run_id}/files/flame-api-def456.svg`);
    expect(flame.getAttribute("target")).toBe("_blank");
    expect(flame.getAttribute("rel")).toContain("noopener");
    const plans = getByRole("region", { name: "Slow plans" });
    const log = within(plans).getByRole("link", { name: /auto_explain.log/ });
    expect(log.getAttribute("href")).toBe(`/harness/runs/${r.run_id}/files/auto_explain.log`);
    expect(plans.querySelector("details#plan-0 pre")?.textContent).toContain("Function Scan on read_grouped_head");
    // a flame graph not taken has no link
    if (!("taken" in r.flames)) throw new Error("the fixture's flames are taken");
    r.flames = { taken: [r.flames.taken[1]!] };
    cleanup();
    const again = render(<ProfileView report={r} />);
    expect(within(again.getByRole("region", { name: "Flame graphs" })).queryAllByRole("link").length).toBe(0);
  });
  test("an off section says why instead of being empty", async () => {
    const r = await report();
    r.workers = { off: "Prometheus was off" };
    const { getByRole } = render(<ProfileView report={r} />);
    expect(within(getByRole("region", { name: "Posting steps by process" })).getByText(/Prometheus was off/)).toBeTruthy();
  });
  test("a profile.json from before batch intake (per-worker outer stages) still renders, with its workers' tables", async () => {
    const old = await fixture<ProfileReport>("profile-pre-batch.json");
    expect(isProfileReport(old)).toBe(true);
    const { getByRole } = render(<ProfileView report={old} />);
    const w = within(getByRole("region", { name: "Posting steps by process" }));
    expect(w.getByText(/handle 1,000 commands/)).toBeTruthy();
    expect(w.getByRole("table", { name: "worker 1" })).toBeTruthy();
    expect(w.getAllByText("read").length).toBeGreaterThan(0);
    expect(within(w.getByRole("table", { name: "over queue depth" })).getByText(/read 20\.0%/)).toBeTruthy();
    expect(getByRole("region", { name: "Worker round trips" })).toBeTruthy();
  });
  test("Profile fetches GET /runs/{id}/profile; a 404 says there is no profile", async () => {
    const spy = spyOn(harness, "profile").mockResolvedValue(await report());
    const { getByRole } = render(<Profile runId="r9" />);
    await waitFor(() => expect(getByRole("region", { name: "Summary" })).toBeTruthy());
    expect(spy).toHaveBeenCalledWith("r9");
    cleanup();
    spy.mockRejectedValue(new Error("no profile"));
    const { findByRole } = render(<Profile runId="r8" />);
    expect((await findByRole("alert")).textContent).toContain("no profile");
  });
});

describe("history", () => {
  const base = (): Results => ({
    params: { profile: "baseline", seed: 1, workers: 4, accounts: 500, commands_per_day: 20, shape: { closed: { c: 16 } } },
    ledger_rows_end: 1, metrics: { on: true, scrape_interval_s: 1 },
    headline: { published_per_s_median: 8, published_per_s_p5: 4, accept_p99_ms: 1, publish_p99_ms: 1, ordinary_roll_s: 1 },
    published_per_s: [],
  });
  const withP = (o: Partial<Results["params"]>): Results => { const r = base(); Object.assign(r.params, o); return r; };
  test("the key includes api_replicas, api_db_connections and prepared_statements on both axes", () => {
    for (const axis of ["workers", "volume"] as const) {
      const k = comparableKey(base(), axis);
      expect(comparableKey(withP({ api_replicas: 3 }), axis)).not.toBe(k);
      expect(comparableKey(withP({ api_db_connections: 8 }), axis)).not.toBe(k);
      expect(comparableKey(withP({ prepared_statements: true }), axis)).not.toBe(k);
      // a result written before the switches existed is the defaults: 1, 1, off
      expect(comparableKey(withP({ api_replicas: 1, api_db_connections: 1, prepared_statements: false }), axis)).toBe(k);
    }
  });
  test("the group label names the switches when they are not the defaults", () => {
    expect(groupLabel(withP({}), "workers")).not.toContain("replicas");
    expect(groupLabel(withP({ api_replicas: 3, api_db_connections: 8, prepared_statements: true }), "volume")).toContain("api×3 · conn 8 · prepared");
  });
  test("the worker read share and the api prepare share are metrics read from the profile", async () => {
    const r = await report();
    const read = metricDef("worker_read_share"), prep = metricDef("api_prepare_share");
    expect(read.source).toBe("profile");
    // batch workers have no `read` stage: none in a new report, the two workers' mean in an old one
    expect(read.pick!(r)).toBeNull();
    expect(read.pick!(await fixture<ProfileReport>("profile-pre-batch.json"))).toBeCloseTo(0.25, 6); // read shares 0.3 and 0.2
    expect(prep.pick!(r)).toBeCloseTo(0.2, 6); // the api's `all` prepare row
    r.workers = { off: "x" }; r.api.stages = { off: "x" };
    expect(read.pick!(r)).toBeNull();
    expect(prep.pick!(r)).toBeNull();
  });
  test("the history store loads a run's profile once, and a failure is remembered as none", async () => {
    const profile = mock(async (id: string) => (id === "bad" ? Promise.reject(new Error("404")) : await report()));
    const store = createHistoryStore({ runs: async () => [], results: async () => base(), profile });
    await store.getState().loadProfile("a"); await store.getState().loadProfile("a");
    expect(profile).toHaveBeenCalledTimes(1);
    expect(store.getState().profiles.a?.run_id).toBeTruthy();
    await store.getState().loadProfile("bad");
    expect(store.getState().profiles.bad).toBeNull();
  });
  const report = () => fixture<ProfileReport>("profile.json");
});
