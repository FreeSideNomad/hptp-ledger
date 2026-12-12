import { afterEach, beforeEach, describe, expect, mock, spyOn, test } from "bun:test";
import { cleanup, render, within } from "@testing-library/react";
import { runStore } from "../src/store/run";
import { promStore } from "../src/store/prom";
import type { Snapshot } from "../src/api/types";
import { baseSnapshot, baseStatus, promContainers, promOff, promOn } from "./liveFixtures";
import { fixture } from "./fixtures";
import { edgeState } from "../src/ui/live/Edge";
import { BatchTiles, batchInstances, busyShare } from "../src/ui/live/BatchTiles";
import { recentRate } from "../src/ui/live/format";
import { Diagram, driverLabel } from "../src/ui/live/Diagram";
import { Kpis } from "../src/ui/live/Kpis";
import { Findings } from "../src/ui/live/Findings";

const uplotCalls: Array<{ opts: any; data: any[][] }> = [];
mock.module("uplot", () => ({
  default: class {
    constructor(opts: any, data: any[][]) { uplotCalls.push({ opts, data }); }
    setData(data: any[][]) { uplotCalls.push({ opts: null, data }); }
    setSize() {}
    destroy() {}
  },
}));
const { RecentChart, chartData, hasQueue } = await import("../src/ui/live/RecentChart");

beforeEach(async () => {
  uplotCalls.length = 0;
  runStore.setState({ runId: "r1", status: await baseStatus(), snapshots: [await baseSnapshot()], findings: [], streaming: true, error: null });
  promStore.getState().set(promOn());
});
afterEach(() => { cleanup(); runStore.setState({ runId: null, status: null, snapshots: [], findings: [] }); promStore.getState().clear(); });

describe("edgeState", () => {
  test("null and zero are still", () => {
    expect(edgeState(null).animated).toBe(false);
    expect(edgeState(0).animated).toBe(false);
  });
  test("10/s and 10,000/s animate, the faster rate with the shorter duration", () => {
    const slow = edgeState(10), fast = edgeState(10_000);
    expect(slow.animated && fast.animated).toBe(true);
    expect(slow.durationS).toBeCloseTo(2.1, 5);
    expect(fast.durationS).toBeCloseTo(0.6, 5);
    expect(fast.durationS).toBeLessThan(slow.durationS);
  });
  test("the duration is clamped to 0.25 s and 2.2 s", () => {
    expect(edgeState(1e12).durationS).toBe(0.25);
    expect(edgeState(0.01).durationS).toBe(2.2);
  });
});

describe("busyShare", () => {
  test("null is no share and not idle", () => expect(busyShare(null, 8)).toEqual({ share: null, idle: false }));
  test("the share is of the container's workers", () => {
    expect(busyShare(5.6, 8).share).toBeCloseTo(0.7, 9);
    expect(busyShare(0.8, 1)).toEqual({ share: 0.8, idle: false });
  });
  test("idle is below 0.05 of each worker", () => {
    expect(busyShare(0.03, 1)).toEqual({ share: 0.03, idle: true });
    expect(busyShare(0.05, 1).idle).toBe(false);
    // 0.3 of 8 workers is under 0.05 each: idle; 0.4 is not
    expect(busyShare(0.3, 8).idle).toBe(true);
    expect(busyShare(0.4, 8).idle).toBe(false);
  });
});

describe("the driver node", () => {
  test("names the intake", () => {
    expect(driverLabel(undefined, false)).toBe("online commands");
    expect(driverLabel("online", true)).toBe("open-loop staircase");
    expect(driverLabel("batch", false)).toBe("batch files");
    expect(driverLabel("mixed", false)).toBe("online + batch files");
    expect(driverLabel("mixed", true)).toBe("staircase + batch files");
  });
  test("a batch run's driver reads batch files, not plan 10 drive", async () => {
    runStore.setState({ snapshots: [{ ...(await baseSnapshot()), intake: "batch", staircase: null }] });
    const driver = within(render(<Diagram />).getByRole("region", { name: "hptp-load driver" }));
    expect(driver.getByText("batch files")).toBeTruthy();
    expect(driver.queryByText("plan 10 drive")).toBeNull();
  });
});

describe("Diagram", () => {
  const names = [
    "hptp-load driver", "intake API", "batch queue", "batch workers", "day rolls", "PostgreSQL", "Debezium",
    "Kafka events", "archiver", "MinIO archive bucket", "GL", "GL schema + bucket", "read store", "MongoDB",
    "reconciliation", "reports bucket", "harness observe",
  ];
  test("every node of the spec's table is a labelled region", () => {
    const { getByRole } = render(<Diagram />);
    for (const n of names) expect(getByRole("region", { name: n }), n).toBeTruthy();
  });
  test("nodes carry the names hptp-ledger gives them", () => {
    const { getAllByText } = render(<Diagram />);
    for (const t of ["batch", "ledger-outbox", "account", "ledger_entry", "command_outcome", "hptp-archiver", "hptp-gl", "hptp-readstore", "hptp-recon", "accounts", "postings", "rejections", "position_history"])
      expect(getAllByText(t, { exact: false }).length, t).toBeGreaterThan(0);
    expect(getAllByText("events").length).toBeGreaterThan(0);
  });
  test("there is no outbox row on PostgreSQL", () => {
    const pg = within(render(<Diagram />).getByRole("region", { name: "PostgreSQL" }));
    expect(pg.queryByText("outbox")).toBeNull();
  });
  test("the batch node shows queued batches, open and parked partitions, lines per second and restarts", () => {
    const node = render(<Diagram />).getByRole("region", { name: "batch queue" });
    expect(node.textContent).toContain("queued batches1");
    expect(node.textContent).toContain("open partitions17");
    expect(node.textContent).toContain("parked partitions1");
    expect(node.textContent).toContain("lines/s942");
    expect(node.textContent).toContain("failed/s2/s");
    expect(node.textContent).toContain("top reasonlock_contention");
    expect(node.textContent).toContain("lock retries/s5");
    expect(node.textContent).toContain("pass restarts1");
    expect(node.textContent).toContain("stalled s0");
  });
  test("failed lines are amber with their top reason; none says none", () => {
    promStore.getState().set({ ...promOn(), "batch.failed_per_s": [
      { labels: { reason: "earlier_line_failed" }, value: 3 }, { labels: { reason: "lock_contention" }, value: 1 }] });
    const n = within(render(<Diagram />).getByRole("region", { name: "batch queue" }));
    expect(n.getByText("failed/s").nextElementSibling!.textContent).toBe("4/s");
    expect(n.getByText("failed/s").nextElementSibling!.getAttribute("style") ?? "").toContain("amber");
    expect(n.getByText("top reason").nextElementSibling!.textContent).toBe("earlier_line_failed");
    cleanup();
    promStore.getState().set({ ...promOn(), "batch.failed_per_s": [] });
    const n2 = within(render(<Diagram />).getByRole("region", { name: "batch queue" }));
    expect(n2.getByText("top reason").nextElementSibling!.textContent).toBe("none");
  });
  test("the queue node is amber above 2 batches of open partitions (128) and magenta above 8 (512)", () => {
    const color = () => (render(<Diagram />).getByRole("region", { name: "batch queue" }).querySelector(".nt") as HTMLElement).style.color;
    for (const [n, want] of [[128, "cyan"], [129, "amber"], [512, "amber"], [513, "magenta"]] as const) {
      cleanup();
      promStore.getState().set({ ...promOn(), "batch.partitions_open": [{ labels: {}, value: n }] });
      expect(color(), String(n)).toContain(want);
    }
  });
  test("the intake API shows the batch lines loaded per second", () => {
    const api = within(render(<Diagram />).getByRole("region", { name: "intake API" }));
    expect(api.getByText("batch lines in/s").nextElementSibling!.textContent).toBe("1,200/s");
  });
  test("a parked partition is magenta (it waits for an operator); none is not", () => {
    const style = (n: HTMLElement) => within(n).getByText("parked partitions").nextElementSibling!.getAttribute("style") ?? "";
    expect(style(render(<Diagram />).getByRole("region", { name: "batch queue" }))).toContain("magenta");
    cleanup();
    promStore.getState().set({ ...promOn(), "batch.partitions_parked": [{ labels: {}, value: 0 }] });
    expect(style(render(<Diagram />).getByRole("region", { name: "batch queue" }))).not.toContain("magenta");
  });
  test("a stalled partition is amber above 60 s and magenta above 300 s", () => {
    const style = () => within(render(<Diagram />).getByRole("region", { name: "batch queue" })).getByText("stalled s").nextElementSibling!.getAttribute("style") ?? "";
    for (const [secs, want, not] of [[30, null, "amber"], [61, "amber", "magenta"], [301, "magenta", "amber"]] as const) {
      cleanup();
      promStore.getState().set({ ...promOn(), "batch.stalled_s": [{ labels: {}, value: secs }] });
      const st = style();
      if (want) expect(st).toContain(want);
      expect(st).not.toContain(not);
    }
  });
  test("without the partitions gauge the open partitions come from the harness's snapshot", () => {
    promStore.getState().set({ ...promOn(), "batch.partitions_open": null });
    const node = render(<Diagram />).getByRole("region", { name: "batch queue" });
    expect(node.textContent).toContain("open partitions0"); // runs-id-metrics.json: queue.parked 0, read as partitions_open
  });
  test("a batch-worker tile per instance, with its busy share of its workers and its group p99", () => {
    const { getAllByRole } = render(<BatchTiles values={promOn()} />);
    const tiles = getAllByRole("listitem");
    expect(tiles).toHaveLength(1);
    expect(tiles[0]!.textContent).toContain("10.0.0.5:9100");
    expect(tiles[0]!.textContent).toContain("70%");
    expect(tiles[0]!.textContent).toContain("5.6 of 8 busy");
    expect(within(tiles[0]!).getByRole("meter").getAttribute("aria-valuenow")).toBe("0.7");
    expect(tiles[0]!.textContent).toContain("31 ms");
    expect(within(tiles[0]!).getByRole("meter")).toBeTruthy();
  });
  test("the batch workers node counts its containers and holds their tiles", () => {
    const w = within(render(<Diagram />).getByRole("region", { name: "batch workers" }));
    expect(w.getByText("batch-worker × 1")).toBeTruthy();
    expect(w.getAllByRole("listitem")).toHaveLength(1);
  });
  test("without a worker count the share is of the default 8 workers", () => {
    const { getByRole } = render(<BatchTiles values={{ ...promOn(), "batch.workers": null }} />);
    expect(getByRole("listitem").textContent).toContain("5.6 of 8 busy");
    expect(getByRole("listitem").getAttribute("title")).toContain("assumed");
  });
  test("a busy share below 0.05 of each worker is labelled idle in words", () => {
    promStore.getState().set({ ...promOn(), "batch.busy": [{ labels: { instance: "10.0.0.5:9100" }, value: 0.3 }] });
    const w = within(render(<Diagram />).getByRole("region", { name: "batch workers" }));
    expect(within(w.getByRole("listitem")).getByText("idle")).toBeTruthy();
  });
  test("every edge svg is aria-hidden", () => {
    const { container } = render(<Diagram />);
    const svgs = container.querySelectorAll("svg");
    expect(svgs.length).toBeGreaterThan(10);
    for (const s of svgs) expect(s.getAttribute("aria-hidden")).toBe("true");
  });
  test("edges animate with the rate: still at zero, faster at a higher rate", () => {
    const v = promOn();
    v["kafka.in_per_s"] = [{ labels: {}, value: 0 }];
    promStore.getState().set(v);
    const { container } = render(<Diagram />);
    const flows = [...container.querySelectorAll<SVGPathElement>("path.flow")];
    expect(flows.length).toBeGreaterThan(10);
    expect(container.querySelectorAll("path.flow.paused").length).toBeGreaterThan(0);
    expect(container.querySelectorAll("path.flow:not(.paused)").length).toBeGreaterThan(0);
  });
  test("no edge carries Kafka's rate from reconciliation to the reports bucket; the other consumers keep theirs", () => {
    promStore.getState().set(promOn());
    const { container } = render(<Diagram />);
    const down = (x: number) => container.querySelectorAll(`path.flow[d^="M${x + 100} "]`);
    // CONSUMER_X = [20, 270, 520, 770, 1020]: archiver, GL, read store above their stores
    for (const x of [20, 270, 520]) expect(down(x).length).toBe(1);
    expect(down(770).length).toBe(0);
  });
  test("with every Prometheus value null the Prometheus-fed counters show a dash and 'metrics off'; the harness's own stay", () => {
    promStore.getState().set(promOff());
    const { getByRole, getAllByText } = render(<Diagram />);
    expect(getAllByText("metrics off").length).toBeGreaterThanOrEqual(6);
    const intake = within(getByRole("region", { name: "intake API" }));
    expect(intake.getByText("metrics off")).toBeTruthy();
    expect(intake.getAllByText("—").length).toBeGreaterThan(0);
    const queue = within(getByRole("region", { name: "batch queue" }));
    // the harness's own figures stay: the queue's messages and (no gauge) the snapshot's open partitions
    expect(queue.getByText("118")).toBeTruthy();
    expect(queue.getByText("open partitions").nextElementSibling!.textContent).toBe("0");
    expect(queue.getByText("lines/s").nextElementSibling!.textContent).toBe("—");
    expect(within(getByRole("region", { name: "archiver" })).getByText("9")).toBeTruthy();
    expect(within(getByRole("region", { name: "GL" })).getByText("17")).toBeTruthy();
    expect(within(getByRole("region", { name: "read store" })).getByText("42")).toBeTruthy();
    const recon = within(getByRole("region", { name: "reconciliation" }));
    expect(recon.getByText("4.5 s")).toBeTruthy();
    const obs = within(getByRole("region", { name: "harness observe" }));
    expect(obs.getByText("1")).toBeTruthy();
    const driver = within(getByRole("region", { name: "hptp-load driver" }));
    expect(driver.getByText("841")).toBeTruthy();
    expect(driver.getByText("14.2 ms")).toBeTruthy();
  });
  test("with metrics off the batch workers node reads x dash, not x 0", () => {
    promStore.getState().set(promOff());
    const w = within(render(<Diagram />).getByRole("region", { name: "batch workers" }));
    expect(w.getByText("batch-worker × —")).toBeTruthy();
    expect(w.queryByText("batch-worker × 0")).toBeNull();
  });
  test("the workers' edges run at the batch lines per second", () => {
    const { container } = render(<Diagram />);
    for (const d of ["M650 90 L690 90", "M970 110 L1010 110"]) {
      const edge = container.querySelector<SVGPathElement>(`path.flow[d="${d}"]`)!;
      expect(edge.style.animationDuration).toBe(`${edgeState(942).durationS.toFixed(2)}s`);
    }
  });
  test("an animated edge carries the animationDuration of edgeState for its rate", async () => {
    const snap = await baseSnapshot();
    const rate = recentRate(snap.throughput.accepted_per_s);
    expect(rate).not.toBeNull();
    const { container } = render(<Diagram />);
    const edge = container.querySelector<SVGPathElement>('path.flow[d="M210 90 L250 90"]')!;
    expect(edge.classList.contains("paused")).toBe(false);
    expect(edge.style.animationDuration).toBe(`${edgeState(rate).durationS.toFixed(2)}s`);
  });
  test("the intake API node shows the API's decided answers per second (200, 201 and 422)", () => {
    const intake = within(render(<Diagram />).getByRole("region", { name: "intake API" }));
    expect(intake.getByText("decided/s")).toBeTruthy();
    expect(intake.getByText("830/s")).toBeTruthy();
    expect(intake.queryByText("202/s")).toBeNull();
  });
  test("the API to batch queue edge runs at the uploaded lines per second; no upload leaves it still", () => {
    const { container } = render(<Diagram />);
    const edge = container.querySelector<SVGPathElement>('path.flow[d="M420 90 L460 90"]')!;
    expect(edge.classList.contains("paused")).toBe(false);
    expect(edge.style.animationDuration).toBe(`${edgeState(1200).durationS.toFixed(2)}s`);
    cleanup();
    // online answers alone do not go through the batch queue
    promStore.getState().set({ ...promOn(), "batch.uploaded_per_s": [{ labels: {}, value: 0 }] });
    const still = render(<Diagram />).container.querySelector<SVGPathElement>('path.flow[d="M420 90 L460 90"]')!;
    expect(still.classList.contains("paused")).toBe(true);
  });
  test("with metrics on there is no 'metrics off'", () => {
    const { queryAllByText } = render(<Diagram />);
    expect(queryAllByText("metrics off").length).toBe(0);
  });
  test("the reconciliation node shows held accounts by cause, pass p99 and discrepancies", () => {
    const recon = within(render(<Diagram />).getByRole("region", { name: "reconciliation" }));
    expect(recon.getByText("held readstore_pending")).toBeTruthy();
    expect(recon.getByText("3")).toBeTruthy();
    expect(recon.queryByText("held gl_manifest")).toBeNull();
    expect(recon.getByText("0.3 s")).toBeTruthy();
    expect(recon.getByText("discrepancies").nextElementSibling!.getAttribute("style") ?? "").not.toContain("magenta");
    cleanup();
    promStore.getState().set({ ...promOn(), "recon.held": [{ labels: { cause: "gl_manifest" }, value: 0 }], "recon.discrepancies": [{ labels: {}, value: 2 }] });
    const r2 = within(render(<Diagram />).getByRole("region", { name: "reconciliation" }));
    expect(r2.getByText("held: none")).toBeTruthy();
    expect(r2.getByText("discrepancies").nextElementSibling!.getAttribute("style")).toContain("magenta");
  });
  test("the reconciliation node and the stores below it do not overlap", () => {
    const { getByRole } = render(<Diagram />);
    const box = (n: string) => getByRole("region", { name: n }) as HTMLElement;
    const r = box("reconciliation"), b = box("reports bucket");
    expect(parseFloat(r.style.top) + parseFloat(r.style.height)).toBeLessThan(parseFloat(b.style.top));
  });
  test("the reconciliation node shows output lag and harness observe shows findings", () => {
    const { getByRole } = render(<Diagram />);
    const recon = within(getByRole("region", { name: "reconciliation" }));
    expect(recon.getByText("output lag report")).toBeTruthy();
    const obs = within(getByRole("region", { name: "harness observe" }));
    expect(obs.getByText("expected")).toBeTruthy();
    expect(obs.getByText("unexpected")).toBeTruthy();
  });
  test("a snapshot before the first sample: no 'null' text, the queue and lags show dashes", async () => {
    runStore.setState({ snapshots: [await fixture<Snapshot>("runs-id-metrics-early.json")] });
    // messages and open partitions from the early snapshot (null), the gauge off
    promStore.getState().set({ ...promOn(), "batch.partitions_open": null });
    const { container, getByRole } = render(<Diagram />);
    expect(container.textContent).not.toContain("null");
    const queue = within(getByRole("region", { name: "batch queue" }));
    expect(queue.getByText("messages").nextElementSibling!.textContent).toBe("—");
    expect(queue.getByText("open partitions").nextElementSibling!.textContent).toBe("—");
    expect(within(getByRole("region", { name: "GL" })).getAllByText("—").length).toBeGreaterThan(0);
  });
  test("day rolls show rolls/s by catch_up and command", () => {
    const rolls = within(render(<Diagram />).getByRole("region", { name: "day rolls" }));
    expect(rolls.getByText("catch_up")).toBeTruthy();
    expect(rolls.getByText("command")).toBeTruthy();
  });
});

describe("Diagram before any batch (the online path only)", () => {
  test("no batch-worker series: the panel says so, not an empty block", () => {
    promStore.getState().set({ ...promOn(), "batch.busy": [] });
    const w = within(render(<Diagram />).getByRole("region", { name: "batch workers" }));
    expect(w.getByText("no batch-worker samples yet")).toBeTruthy();
    expect(w.queryAllByRole("listitem")).toHaveLength(0);
  });
});

describe("Diagram with several batch-worker containers", () => {
  test("one tile per instance, in address order, each with its own busy share", () => {
    promStore.getState().set(promContainers(["172.18.0.12:9100", "172.18.0.9:9100"]));
    const w = within(render(<Diagram />).getByRole("region", { name: "batch workers" }));
    expect(w.getByText("batch-worker × 2")).toBeTruthy();
    const tiles = w.getAllByRole("listitem");
    expect(tiles.map((t) => t.getAttribute("aria-label"))).toEqual(["batch-worker 172.18.0.9:9100", "batch-worker 172.18.0.12:9100"]);
    expect(tiles[0]!.textContent).toContain("60%"); // 172.18.0.9 is the fixture's second instance: 0.6
    expect(tiles[1]!.textContent).toContain("50%");
    // each tile its own p99: the fixture's second instance 11 ms, the first 10 ms
    expect(tiles[0]!.textContent).toContain("11 ms");
    expect(tiles[1]!.textContent).toContain("10 ms");
    expect(w.getAllByRole("meter")).toHaveLength(2);
  });
  test("batchInstances reads the busy query's instances in address order", () => {
    expect(batchInstances(promContainers(["10.0.0.20:9100", "10.0.0.3:9100"]))).toEqual(["10.0.0.3:9100", "10.0.0.20:9100"]);
    expect(batchInstances(promOff())).toEqual([]);
  });
  test("8 containers render within the diagram's width, and the node holds its rows of tiles", () => {
    const ips = Array.from({ length: 8 }, (_, i) => `172.18.0.${20 - 2 * i}:9100`);
    promStore.getState().set(promContainers(ips));
    const { getByRole } = render(<Diagram />);
    const node = getByRole("region", { name: "batch workers" });
    expect(within(node).getAllByRole("listitem")).toHaveLength(8);
    expect(parseFloat(node.style.left) + parseFloat(node.style.width)).toBeLessThanOrEqual(1240);
    expect(parseFloat(node.style.height)).toBeGreaterThanOrEqual(2 * 80); // two rows of four
  });
});

describe("Kpis", () => {
  const tiles = ["published/s", "decided/s", "p99 answer", "p99 publish", "queue depth", "max consumer lag", "day"];
  test("seven tiles, each names its source", () => {
    const { getByRole } = render(<Kpis />);
    for (const t of tiles) {
      const tile = within(getByRole("region", { name: `KPI ${t}` }));
      expect(tile.getByText(/^source: /), t).toBeTruthy();
    }
  });
  test("p99 values come from Snapshot.latency_ms", async () => {
    const { getByRole } = render(<Kpis />);
    expect(within(getByRole("region", { name: "KPI p99 answer" })).getByText("14.2 ms")).toBeTruthy();
    expect(within(getByRole("region", { name: "KPI p99 publish" })).getByText("130.8 ms")).toBeTruthy();
    expect(within(getByRole("region", { name: "KPI queue depth" })).getByText("118")).toBeTruthy();
    expect(within(getByRole("region", { name: "KPI max consumer lag" })).getByText("42")).toBeTruthy();
    expect(within(getByRole("region", { name: "KPI published/s" })).getByText("830")).toBeTruthy();
    expect(within(getByRole("region", { name: "KPI day" })).getByText("2026-01-02")).toBeTruthy();
  });
  test("a snapshot before the first sample (day, queue and lag null) shows dashes, not 0 or null", async () => {
    runStore.setState({ snapshots: [await fixture<Snapshot>("runs-id-metrics-early.json")] });
    const { getByRole } = render(<Kpis />);
    for (const k of ["queue depth", "max consumer lag", "day"]) {
      expect([k, within(getByRole("region", { name: `KPI ${k}` })).queryByText("—") !== null]).toEqual([k, true]);
    }
  });
  test("max consumer lag is the most of the lags that are known", async () => {
    const b = await baseSnapshot();
    runStore.setState({ snapshots: [{ ...b, lag: { readstore: null, gl: 17, archiver: null } }] });
    const { getByRole } = render(<Kpis />);
    expect(within(getByRole("region", { name: "KPI max consumer lag" })).getByText("17")).toBeTruthy();
  });
  test("no snapshot yet shows dashes", () => {
    runStore.setState({ snapshots: [] });
    const { getByRole } = render(<Kpis />);
    expect(within(getByRole("region", { name: "KPI p99 answer" })).getByText("—")).toBeTruthy();
  });
  test("the queue depth is amber above 128 messages (2 batches) and magenta above 512 (8)", async () => {
    const b = await baseSnapshot();
    for (const [depth, want] of [[128, "cyan"], [129, "amber"], [512, "amber"], [513, "magenta"]] as const) {
      cleanup();
      runStore.setState({ snapshots: [{ ...b, queue: { ...b.queue, depth } }] });
      const v = within(render(<Kpis />).getByRole("region", { name: "KPI queue depth" })).getByText(String(depth));
      expect(v.getAttribute("style") ?? "", String(depth)).toContain(want);
    }
  });
  test("a staircase snapshot shows the step's offered rate in place of the queue depth", async () => {
    const b = await baseSnapshot();
    const st = (await fixture<{ staircase: NonNullable<Snapshot["staircase"]> }>("results-staircase.json")).staircase;
    runStore.setState({ snapshots: [{ ...b, staircase: { ...st, current_step: 2 } }] });
    const { getByRole, queryByRole } = render(<Kpis />);
    expect(within(getByRole("region", { name: "KPI offered/s" })).getByText("600")).toBeTruthy();
    expect(queryByRole("region", { name: "KPI queue depth" })).toBeNull();
  });
  test("decided/s and p99 answer read decided_per_s and answered when present, accepted_per_s and accept otherwise", async () => {
    const b = await baseSnapshot();
    const ser = (v: number): Array<[number, number]> => Array.from({ length: 8 }, (_, i) => [1796811705 + i, i < 6 ? v : 0]);
    const p = { ...b.latency_ms.accept, p99: 3.5 };
    runStore.setState({ snapshots: [{ ...b, throughput: { ...b.throughput, decided_per_s: ser(500) }, latency_ms: { ...b.latency_ms, answered: p } }] });
    const { getByRole } = render(<Kpis />);
    expect(within(getByRole("region", { name: "KPI decided/s" })).getByText("500")).toBeTruthy();
    expect(within(getByRole("region", { name: "KPI p99 answer" })).getByText("3.5 ms")).toBeTruthy();
    cleanup();
    runStore.setState({ snapshots: [b] });
    const old = render(<Kpis />);
    expect(within(old.getByRole("region", { name: "KPI decided/s" })).getByText("841")).toBeTruthy();
  });
});

describe("recentRate", () => {
  const ser = (...v: number[]): Array<[number, number]> => v.map((x, i) => [100 + i, x]);
  test("the mean of the 5 complete seconds before the newest 2 buckets", () => {
    expect(recentRate(ser(1000, 1000, 100, 200, 300, 400, 500, 7, 9))).toBe(300);
  });
  test("the partial newest buckets are ignored", () => {
    expect(recentRate(ser(400, 400, 400, 400, 400, 0, 0))).toBe(400);
    expect(recentRate(ser(400, 400, 400, 400, 400, 55, 0))).toBe(400);
  });
  test("barrier zeros inside the window are averaged in", () => {
    expect(recentRate(ser(286, 0, 287, 1, 290, 0, 0))).toBeCloseTo(172.8, 5); // (286+0+287+1+290)/5
  });
  test("a short series averages what is complete; fewer than 1 complete second is null", () => {
    expect(recentRate(ser(10, 20, 30, 0, 0))).toBe(20);
    expect(recentRate(ser(10, 0, 0))).toBe(10);
    expect(recentRate(ser(10, 0))).toBeNull();
    expect(recentRate([])).toBeNull();
    expect(recentRate(undefined)).toBeNull();
  });
});

describe("chartData", () => {
  const iso = (t: number) => new Date(t * 1000 + 418).toISOString();
  const snapAt = async (t: number, depth: number | null, series: Array<[number, number]>): Promise<Snapshot> => {
    const b = await baseSnapshot();
    return { ...b, at: iso(t), throughput: { ...b.throughput, decided_per_s: series, published_per_s: series }, queue: { depth, partitions_open: 0 } };
  };
  test("decided/s is the newest series without its 2 partial buckets; published/s at the same seconds", async () => {
    const [xs, dec, pub] = chartData([await snapAt(105, 1, [[100, 5], [101, 6], [102, 7], [103, 8], [104, 9], [105, 0]])]);
    expect(xs).toEqual([100, 101, 102, 103]);
    expect(dec).toEqual([5, 6, 7, 8]);
    expect(pub).toEqual([5, 6, 7, 8]);
  });
  test("without decided_per_s the chart reads accepted_per_s", async () => {
    const b = await baseSnapshot();
    const [, dec] = chartData([b]);
    expect(dec.slice(0, 5)).toEqual([841, 841, 841, 841, 841]);
  });
  test("queue depth is aligned by the second of each snapshot, null where none fell", async () => {
    const series: Array<[number, number]> = [[100, 1], [101, 1], [102, 1], [103, 1], [104, 1], [105, 1], [106, 0], [107, 0]];
    const [xs, , , depth] = chartData([await snapAt(101, 11, []), await snapAt(103, 13, []), await snapAt(105, null, []), await snapAt(107, 17, series)]);
    expect(xs).toEqual([100, 101, 102, 103, 104, 105]);
    expect(depth).toEqual([null, 11, null, 13, null, null]); // 105 sampled as null; 107 is beyond the plotted seconds
  });
  test("a queue that stays at 0 (mechanism A) is no line at all", async () => {
    const series: Array<[number, number]> = [[100, 1], [101, 1], [102, 1], [103, 0], [104, 0]];
    const d = chartData([await snapAt(101, 0, []), await snapAt(104, 0, series)]);
    expect(d[3]).toEqual([null, null, null]);
    expect(hasQueue(d)).toBe(false);
  });
  test("a staircase snapshot carries the plan's offered/s; others carry none", async () => {
    const steps = await fixture<{ staircase: NonNullable<Snapshot["staircase"]> }>("results-staircase.json");
    const st = steps.staircase;
    const t0 = Math.floor(st.start_ms / 1000);
    const series: Array<[number, number]> = Array.from({ length: 40 }, (_, i) => [t0 + i, 100]);
    const plain = await snapAt(t0 + 39, 1, series);
    expect(chartData([plain])[4].every((v) => v === null)).toBe(true);
    const [xs, , , , offered] = chartData([{ ...plain, staircase: st }]);
    // warm-up 5 s at the first rate, then 20 s steps: 200, then 400
    expect(offered[xs.indexOf(t0 + 1)]).toBe(200);
    expect(offered[xs.indexOf(t0 + 26)]).toBe(400);
  });
  test("no snapshots, or an empty series, is an empty chart", async () => {
    expect(chartData([])).toEqual([[], [], [], [], []]);
    expect(chartData([await snapAt(100, 1, [])])[0]).toEqual([]);
  });
  test("only the last 300 s are kept", async () => {
    const series: Array<[number, number]> = Array.from({ length: 310 }, (_, i) => [1000 + i, i]);
    const [xs] = chartData([await snapAt(1309, 1, series)]);
    expect(xs.length).toBe(300);
    expect(xs.at(-1)).toBe(1307);
  });
});

describe("RecentChart", () => {
  test("it draws the last 300 s of complete-second decided/s, published/s and queue depth", async () => {
    const base = await baseSnapshot();
    const series: Array<[number, number]> = Array.from({ length: 300 }, (_, i) => [1000 + i, 10 + i]);
    const at = (t: number) => new Date(t * 1000).toISOString();
    const tp = { ...base.throughput, decided_per_s: series, published_per_s: series };
    runStore.setState({ snapshots: [
      { ...base, at: at(1100), throughput: tp, queue: { depth: 7, partitions_open: 0 } },
      { ...base, at: at(1297), throughput: tp, queue: { depth: 608, partitions_open: 0 } },
    ] });
    const { getByLabelText } = render(<RecentChart />);
    const [xs, dec, pub, depth] = uplotCalls[0]!.data as number[][];
    expect(xs!.length).toBe(298);
    expect(xs![0]).toBe(1000);
    expect(xs!.at(-1)).toBe(1297);
    expect(dec!.at(-1)).toBe(307);
    expect(pub!.at(-1)).toBe(307);
    expect(depth![100]).toBe(7);
    expect(depth![297]).toBe(608);
    expect(depth![5]).toBeNull();
    expect(getByLabelText("Recent throughput").textContent).toContain("307");
    expect(getByLabelText("Recent throughput").textContent).toContain("queue depth");
  });
  test("a new snapshot goes through setData, not a new chart", async () => {
    render(<RecentChart />);
    const n = uplotCalls.length;
    const { act } = await import("@testing-library/react");
    act(() => { runStore.getState().push({ ...runStore.getState().snapshots[0]!, at: "2026-12-09T10:23:00.1Z" }); });
    expect(uplotCalls.slice(n).every((c) => c.opts === null)).toBe(true);
    expect(uplotCalls.length).toBeGreaterThan(n);
  });
});

describe("Findings", () => {
  test("counts, and the unexpected ones listed", () => {
    runStore.setState({ findings: [
      { check: "V3", detail: "posting missing from read store", expected: false, account: 7 },
      { check: "liveness", detail: "reader paused", expected: true },
    ] });
    const { getByText, queryByText } = render(<Findings />);
    expect(getByText(/posting missing from read store/)).toBeTruthy();
    expect(queryByText(/reader paused/)).toBeNull();
    expect(getByText("expected 1")).toBeTruthy();
    expect(getByText("unexpected 1")).toBeTruthy();
  });
});

describe("Findings display of numeric transit and account", () => {
  test("transit 0 and account 0 are shown", () => {
    runStore.setState({ findings: [{ check: "V2", transit: 0, account: 0, detail: "off by one", expected: false }] });
    const { getByText } = render(<Findings />);
    expect(getByText(/V2 transit 0 account 0: off by one/)).toBeTruthy();
  });
});

describe("Debezium events/s", () => {
  test("the node shows the rate of events seen", () => {
    const v = promOn();
    v["debezium.events_per_s"] = [{ labels: {}, value: 830 }];
    promStore.getState().set(v);
    const deb = within(render(<Diagram />).getByRole("region", { name: "Debezium" }));
    expect(deb.getByText("events/s")).toBeTruthy();
    expect(deb.getByText("830/s")).toBeTruthy();
  });
});

describe("Header when the stream is lost", () => {
  test("shows the error with a Reconnect that follows the run again", async () => {
    const { Header } = await import("../src/ui/live/LiveRun");
    const follow = mock((_id: string) => {});
    runStore.setState({ error: new Error("stream_closed"), streaming: false, follow });
    const { getByText, getByRole } = render(<Header />);
    expect(getByText(/stream lost: stream_closed/)).toBeTruthy();
    const { fireEvent } = await import("@testing-library/react");
    fireEvent.click(getByRole("button", { name: /reconnect/i }));
    expect(follow).toHaveBeenCalledWith("r1");
  });
  test("no error, no banner", async () => {
    const { Header } = await import("../src/ui/live/LiveRun");
    const { queryByText } = render(<Header />);
    expect(queryByText(/stream lost/)).toBeNull();
  });
});

describe("live wiring", () => {
  test("a findings failure does not drop the status", async () => {
    const { harness } = await import("../src/api/harness");
    const { startLiveWiring } = await import("../src/ui/live/wiring");
    const st = { ...(await baseStatus()), state: "draining" as const };
    const a = spyOn(harness, "status").mockResolvedValue(st);
    const b = spyOn(harness, "findings").mockRejectedValue(new Error("boom"));
    runStore.setState({ status: null });
    const stop = startLiveWiring();
    await new Promise((r) => setTimeout(r, 20));
    stop(); a.mockRestore(); b.mockRestore();
    expect(runStore.getState().status?.state).toBe("draining");
  });
});
