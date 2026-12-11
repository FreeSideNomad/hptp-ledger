import { afterEach, beforeEach, describe, expect, mock, spyOn, test } from "bun:test";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import type { Results, RunListItem } from "../src/api/types";
import { harness } from "../src/api/harness";
import { createHistoryStore, historyStore } from "../src/store/history";
import { comparableKey, groupLabel, intakeSeries, selColor, slowMachines, SLOW_MACHINE_RATIO } from "../src/ui/history/groups";
import { fixture } from "./fixtures";

const uplotCalls: Array<{ opts: any; data: any[][] }> = [];
mock.module("uplot", () => ({
  default: class {
    constructor(opts: any, data: any[][]) { uplotCalls.push({ opts, data }); }
    setData(data: any[][]) { uplotCalls.push({ opts: null, data }); }
    setSize() {}
    destroy() {}
  },
}));
const { ScatterChart } = await import("../src/ui/history/ScatterChart");
const { RunTable } = await import("../src/ui/history/RunTable");
const { Overlay } = await import("../src/ui/history/Overlay");
const { History } = await import("../src/ui/history/History");

const base = (): Results => ({
  params: { profile: "smoke", seed: 1, workers: 4, accounts: 500, commands_per_day: 20, shape: { closed: { c: 16 } } },
  ledger_rows_end: 10_000,
  metrics: { on: true, scrape_interval_s: 1 },
  headline: { published_per_s_median: 800, published_per_s_p5: 400, accept_p99_ms: 14, publish_p99_ms: 130, ordinary_roll_s: 1.8 },
  published_per_s: [[1, 5], [2, 6]],
});
const mk = (over: { workers?: number; containers?: number; accounts?: number; rows?: number; med?: number; series?: Array<[number, number]>; metricsOn?: boolean }): Results => {
  const r = base();
  if (over.workers) r.params.workers = over.workers;
  if (over.containers) { r.params.worker_containers = over.containers; r.params.workers_total = r.params.workers * over.containers; }
  if (over.accounts) r.params.accounts = over.accounts;
  if (over.rows) r.ledger_rows_end = over.rows;
  if (over.med) r.headline.published_per_s_median = over.med;
  if (over.series) r.published_per_s = over.series;
  if (over.metricsOn !== undefined) r.metrics.on = over.metricsOn;
  return r;
};
const item = (id: string, state: RunListItem["state"] = "passed"): RunListItem =>
  ({ run_id: id, profile: "smoke", state, started_at: "2026-12-08T10:00:00Z", ended_at: "2026-12-08T10:10:00Z" });

beforeEach(() => { uplotCalls.length = 0; historyStore.setState({ runs: [], results: {}, selected: [], metric: "published_per_s_median", filters: {} }); });
afterEach(() => { cleanup(); mock.restore(); });

describe("comparableKey", () => {
  test("runs differing only in workers share a key on the workers axis, not on the volume axis", () => {
    const a = mk({ workers: 2 }), b = mk({ workers: 8 });
    expect(comparableKey(a, "workers")).toBe(comparableKey(b, "workers"));
    expect(comparableKey(a, "volume")).not.toBe(comparableKey(b, "volume"));
  });
  test("runs differing only in volume-side fields (accounts) share a key on the volume axis, not the workers axis", () => {
    const a = mk({ accounts: 100 }), b = mk({ accounts: 900 });
    expect(comparableKey(a, "volume")).toBe(comparableKey(b, "volume"));
    expect(comparableKey(a, "workers")).not.toBe(comparableKey(b, "workers"));
  });
  test("ledger_rows_end never enters a key; metrics on/off and shape do", () => {
    expect(comparableKey(mk({ rows: 1 }), "workers")).toBe(comparableKey(mk({ rows: 99 }), "workers"));
    expect(comparableKey(mk({ metricsOn: false }), "workers")).not.toBe(comparableKey(mk({}), "workers"));
    const open = base(); open.params.shape = { open: { rate: 100 } };
    expect(comparableKey(open, "volume")).not.toBe(comparableKey(base(), "volume"));
  });
});

describe("the image a run was built from (sync-posting)", () => {
  const withImage = (image: string | null | undefined): Results => {
    const r = mk({});
    if (image !== undefined) r.commits = { image };
    return r;
  };
  test("runs that differ only in commits.image fall in two groups, on both axes", () => {
    const a = withImage("aaaaaaa"), b = withImage("bbbbbbb");
    expect(comparableKey(a, "workers")).not.toBe(comparableKey(b, "workers"));
    expect(comparableKey(a, "volume")).not.toBe(comparableKey(b, "volume"));
    expect(comparableKey(withImage("aaaaaaa"), "workers")).toBe(comparableKey(a, "workers"));
  });
  test("runs without an image (before it, or an unknown one) stay together", () => {
    expect(comparableKey(withImage(undefined), "workers")).toBe(comparableKey(withImage(null), "workers"));
    expect(comparableKey(withImage(undefined), "volume")).toBe(comparableKey(mk({}), "volume"));
  });
  test("the group's label names the image's short commit; none, no suffix", () => {
    expect(groupLabel(withImage("0123456789abcdef"), "workers")).toContain("img 0123456");
    expect(groupLabel(withImage(null), "workers")).not.toContain("img");
  });
  test("two images draw as two lines in the history chart", () => {
    historyStore.setState({
      runs: [item("a"), item("b"), item("c"), item("d")],
      results: { a: withImage("aaaaaaa"), b: { ...withImage("aaaaaaa"), params: { ...base().params, workers: 8 } }, c: withImage("bbbbbbb"), d: { ...withImage("bbbbbbb"), params: { ...base().params, workers: 8 } } },
    });
    render(<History />);
    const chart = screen.getByRole("region", { name: /against workers/ });
    expect(within(chart).getAllByText(/^━/)).toHaveLength(2);
  });
});

describe("worker containers (plan 11)", () => {
  const four4 = () => mk({ workers: 4, containers: 4 }), one16 = () => mk({ workers: 16, containers: 1 });
  test("4 containers × 4 and 1 container × 16 are in different groups on both axes", () => {
    expect(comparableKey(four4(), "workers")).not.toBe(comparableKey(one16(), "workers"));
    expect(comparableKey(four4(), "volume")).not.toBe(comparableKey(one16(), "volume"));
  });
  test("a run without worker_containers groups with one written as 1 container", () => {
    const old = mk({ workers: 16 }), now = one16();
    expect(comparableKey(old, "workers")).toBe(comparableKey(now, "workers"));
    expect(comparableKey(old, "volume")).toBe(comparableKey(now, "volume"));
  });
  test("runs differing only in containers × workers per container share the workers-axis key with their own container count", () => {
    expect(comparableKey(mk({ workers: 2, containers: 4 }), "workers")).toBe(comparableKey(four4(), "workers"));
  });
  test("the workers axis plots workers in all: 4 × 4 and 1 × 16 sit at the same x on two lines", () => {
    historyStore.setState({
      runs: [item("a"), item("b"), item("c"), item("d")],
      results: { a: four4(), b: mk({ workers: 2, containers: 4 }), c: one16(), d: mk({ workers: 8, containers: 1 }) },
    });
    const { container } = render(<History />);
    const chart = screen.getByRole("region", { name: /against workers/ });
    const dot = (id: string) => within(chart).getByRole("button", { name: new RegExp(`^${id}:`) });
    expect(dot("a").style.left).toBe(dot("c").style.left);
    expect(dot("a").getAttribute("aria-label")).toContain("workers 16");
    expect(within(chart).getAllByText(/^━/)).toHaveLength(2);
    expect(within(chart).getByText(/4 containers/)).toBeTruthy();
    expect(container.querySelectorAll("polyline").length).toBeGreaterThanOrEqual(2);
  });
  test("the table has a containers column; a run without the field shows 1", () => {
    historyStore.setState({ runs: [item("a"), item("old")], results: { a: four4(), old: mk({ workers: 8 }) } });
    render(<RunTable />);
    const headers = screen.getAllByRole("columnheader").map((h) => h.textContent);
    const col = headers.indexOf("containers");
    expect(col).toBeGreaterThan(0);
    const cell = (id: string) => screen.getByText(id, { selector: "td" }).closest("tr")!.querySelectorAll("td")[col]!.textContent;
    expect([cell("a"), cell("old")]).toEqual(["4", "1"]);
  });
});

describe("intakeSeries", () => {
  const zeros = (from: number, n: number): Array<[number, number]> => Array.from({ length: n }, (_, i) => [from + i, 0]);
  test("drops zero stretches longer than 30 s and concatenates the rest on seconds of intake", () => {
    const s: Array<[number, number]> = [[100, 5], [101, 6], ...zeros(102, 31), [133, 7], [134, 8]];
    expect(intakeSeries(s)).toEqual([[0, 5], [1, 6], [2, 7], [3, 8]]);
  });
  test("keeps a zero stretch of exactly 30 s", () => {
    const s: Array<[number, number]> = [[1, 5], ...zeros(2, 30), [32, 6]];
    expect(intakeSeries(s)).toHaveLength(32);
  });
  test("drops a leading and a trailing idle stretch; a hole in the timestamps ends a stretch", () => {
    expect(intakeSeries([...zeros(0, 40), [40, 9], ...zeros(41, 40)])).toEqual([[0, 9]]);
    expect(intakeSeries([[1, 5], [100, 6]])).toEqual([[0, 5], [1, 6]]);
  });
  test("an empty series is empty", () => expect(intakeSeries([])).toEqual([]));
});

describe("ScatterChart", () => {
  const pts = (xs: number[], group = "g") => xs.map((x, i) => ({ id: `r${i}`, label: `run${i}`, x, y: 100 * (i + 1), group }));
  const left = (name: RegExp) => parseFloat(screen.getByRole("button", { name }).style.left);
  const props = { title: "t", xLabel: "workers", yLabel: "median", format: (n: number) => String(n), selected: [] as string[], onSelect: () => {} };

  test("workers sit on a log2 axis: 1, 2, 4 are evenly spaced", () => {
    render(<ScatterChart {...props} xScale="log2" points={pts([1, 2, 4])} />);
    const [a, b, c] = [left(/run0/), left(/run1/), left(/run2/)];
    expect(b - a).toBeCloseTo(c - b, 3);
    expect(b).toBeGreaterThan(a);
  });
  test("ledger rows sit on a linear axis: 10k, 20k, 40k are proportional", () => {
    render(<ScatterChart {...props} xScale="linear" points={pts([10_000, 20_000, 40_000])} />);
    const [a, b, c] = [left(/run0/), left(/run1/), left(/run2/)];
    expect(c - b).toBeCloseTo(2 * (b - a), 3);
  });
  test("a group of two or more has a line; a group of one has none", () => {
    const points = [...pts([1, 2], "A"), { id: "solo", label: "solo", x: 8, y: 50, group: "B" }];
    const { container } = render(<ScatterChart {...props} xScale="log2" points={points} />);
    expect(container.querySelectorAll("polyline")).toHaveLength(1);
  });
  test("dots are buttons with aria-labels; clicking calls onSelect with the run id", () => {
    const seen: string[] = [];
    render(<ScatterChart {...props} xScale="log2" points={pts([1, 2])} onSelect={(id) => seen.push(id)} />);
    fireEvent.click(screen.getByRole("button", { name: /run1/ }));
    expect(seen).toEqual(["r1"]);
  });
  test("a selected dot says so", () => {
    render(<ScatterChart {...props} xScale="log2" points={pts([1, 2])} selected={["r0"]} />);
    expect(screen.getByRole("button", { name: /run0/ }).getAttribute("aria-pressed")).toBe("true");
    expect(screen.getByRole("button", { name: /run1/ }).getAttribute("aria-pressed")).toBe("false");
  });
});

describe("the CPU probe (machine speed)", () => {
  const probed = (us: number | null): Results => ({
    ...base(), machine: { idle_us: 2_900, during_p50_us: us, during_p90_us: us, samples: 40 },
  });
  test("a run is slow when its probe is more than the ratio above the fastest run shown", () => {
    expect(SLOW_MACHINE_RATIO).toBe(1.15);
    const slow = slowMachines({ a: probed(2_900), b: probed(3_300), c: probed(3_400), d: probed(null), e: base() });
    expect([...slow].sort()).toEqual(["c"]);
  });
  test("the table shows the probe in ms and flags slow runs; a run without it shows a dash", () => {
    historyStore.setState({ runs: [item("fast"), item("slow"), item("old")], results: { fast: probed(2_900), slow: probed(3_600), old: base() } });
    render(<RunTable />);
    const headers = screen.getAllByRole("columnheader").map((h) => h.textContent);
    const col = headers.indexOf("CPU probe");
    expect(col).toBeGreaterThan(0);
    const cell = (id: string) => screen.getByText(id, { selector: "td" }).closest("tr")!.querySelectorAll("td")[col]!;
    expect(cell("fast").textContent).toBe("2.90 ms");
    expect(cell("slow").textContent).toBe("3.60 ms slow");
    expect(cell("slow").getAttribute("title")).toContain("24% slower");
    expect(cell("old").textContent).toBe("—");
  });
});

describe("RunTable and the shared selection", () => {
  const seed = () => historyStore.setState({
    runs: [item("run-a"), item("run-b"), item("run-old")],
    results: { "run-a": mk({ workers: 2, med: 1234 }), "run-b": mk({ workers: 4 }), "run-old": { params: { profile: "smoke" } } as unknown as Results },
  });

  test("rows join GET /runs with cached results", () => {
    seed();
    render(<RunTable />);
    const row = screen.getByText("run-a").closest("tr")!;
    expect(within(row).getByText("2")).toBeTruthy(); // workers
    expect(within(row).getByText("1,234/s")).toBeTruthy();
    expect(within(row).getByText("10,000")).toBeTruthy(); // ledger rows
  });
  test("a run without the ask 3 fields shows em dashes", () => {
    seed();
    render(<RunTable />);
    const row = screen.getByText("run-old").closest("tr")!;
    expect(within(row).getAllByText("—").length).toBeGreaterThanOrEqual(6);
  });
  test("the metrics column shows on and off", () => {
    historyStore.setState({ runs: [item("run-a"), item("run-b")], results: { "run-a": mk({ metricsOn: true }), "run-b": mk({ metricsOn: false }) } });
    render(<RunTable />);
    expect(within(screen.getByText("run-a").closest("tr")!).getByText("on")).toBeTruthy();
    expect(within(screen.getByText("run-b").closest("tr")!).getByText("off")).toBeTruthy();
  });
  test("the checkbox toggles the shared selection", () => {
    seed();
    render(<RunTable />);
    fireEvent.click(screen.getByRole("checkbox", { name: /run-a/ }));
    expect(historyStore.getState().selected).toEqual(["run-a"]);
  });
  test("each result links to its run (findings)", () => {
    seed();
    render(<RunTable />);
    expect(screen.getAllByRole("link", { name: /passed/ })[0]!.getAttribute("href")).toContain("run=run-a");
  });
});

describe("History", () => {
  test("a dot and the table checkbox are one selection; left-out runs are counted and not charted", () => {
    historyStore.setState({
      runs: [item("run-a"), item("run-b"), item("run-old")],
      results: { "run-a": mk({ workers: 2 }), "run-b": mk({ workers: 4 }), "run-old": { params: { profile: "smoke" } } as unknown as Results },
    });
    render(<History />);
    expect(screen.getByText("1 run left out (no comparison fields)")).toBeTruthy();
    const dots = screen.getAllByRole("button", { name: /^run-a/ });
    expect(dots).toHaveLength(2); // one per chart
    expect(screen.queryAllByRole("button", { name: /^run-old/ })).toHaveLength(0);
    fireEvent.click(dots[0]!);
    expect((screen.getByRole("checkbox", { name: /run-a/ }) as HTMLInputElement).checked).toBe(true);
    fireEvent.click(screen.getByRole("checkbox", { name: /run-b/ }));
    expect(historyStore.getState().selected).toEqual(["run-a", "run-b"]);
  });
  test("the left-out count is singular for one run and plural for more", () => {
    const old = { params: { profile: "smoke" } } as unknown as Results;
    historyStore.setState({ runs: [item("run-a"), item("o1"), item("o2")], results: { "run-a": mk({}), o1: old, o2: old } });
    render(<History />);
    expect(screen.getByText("2 runs left out (no comparison fields)")).toBeTruthy();
  });
  test("a scatter legend names each line by its comparable group", () => {
    historyStore.setState({
      runs: [item("a"), item("b")],
      results: { a: mk({ workers: 2, accounts: 1_000_000 }), b: mk({ workers: 8, accounts: 1_000_000 }) },
    });
    render(<History />);
    expect(screen.getAllByText(/smoke · 1\.00M acc · k20 · closed 16 · metrics on/).length).toBe(1);
  });
  test("a group of one run (no line) is still named in the legend, with a dot, and dots carry a tooltip", () => {
    historyStore.setState({
      runs: [item("a"), item("b"), item("c")],
      results: { a: mk({ workers: 2 }), b: mk({ workers: 4 }), c: mk({ workers: 4, containers: 2 }) },
    });
    render(<History />);
    const chart = screen.getByRole("region", { name: /against workers/ });
    expect(within(chart).getAllByText(/^━/)).toHaveLength(1);
    expect(within(chart).getByText(/^● .*2 containers/)).toBeTruthy();
    const dot = within(chart).getByRole("button", { name: /^c:/ });
    expect(dot.getAttribute("title")).toBe(dot.getAttribute("aria-label"));
  });
  test("the metric pills change the charted metric", () => {
    historyStore.setState({ runs: [item("run-a")], results: { "run-a": mk({}) } });
    render(<History />);
    fireEvent.click(screen.getByRole("button", { name: "p99 accept (ms)" }));
    expect(historyStore.getState().metric).toBe("accept_p99_ms");
  });
});

describe("Overlay", () => {
  const sel = (ids: string[], results: Record<string, Results>) =>
    historyStore.setState({ runs: ids.map((i) => item(i)), results, selected: ids });
  test("draws one line per selected run, from full-volume seconds only", () => {
    const idle = Array.from({ length: 40 }, (_, i) => [10 + i, 0] as [number, number]);
    sel(["a", "b"], { a: mk({ series: [[1, 5], ...idle, [60, 7]] }), b: mk({ series: [[1, 1], [2, 2], [3, 3]] }) });
    render(<Overlay />);
    const call = uplotCalls.at(-1)!;
    expect(call.data).toHaveLength(3); // x + two runs
    expect(call.data[1]).toEqual([5, 7, null]);
    expect(call.data[2]).toEqual([1, 2, 3]);
    expect(call.opts.series).toHaveLength(3);
  });
  test("draws at most six runs", () => {
    const ids = ["a", "b", "c", "d", "e", "f", "g"];
    historyStore.setState({ runs: ids.map((i) => item(i)), results: Object.fromEntries(ids.map((i) => [i, mk({})])), selected: ids });
    render(<Overlay />);
    expect(uplotCalls.at(-1)!.data).toHaveLength(7);
  });
  test("colours follow the index in the full selection; a run without compare fields is listed as no series", () => {
    historyStore.setState({
      runs: [item("a"), item("old"), item("c")],
      results: { a: mk({}), old: { params: { profile: "smoke" } } as unknown as Results, c: mk({}) },
      selected: ["a", "old", "c"],
    });
    render(<Overlay />);
    const strokes = uplotCalls.at(-1)!.opts.series.slice(1).map((x: any) => x.stroke);
    expect(strokes).toEqual([selColor(0), selColor(2)]);
    expect(screen.getByText(/old · no series/)).toBeTruthy();
  });
  test("deselecting a run listed as no series re-colours the lines", () => {
    historyStore.setState({
      runs: [item("a"), item("old"), item("c")],
      results: { a: mk({}), old: { params: { profile: "smoke" } } as unknown as Results, c: mk({}) },
      selected: ["a", "old", "c"],
    });
    render(<Overlay />);
    act(() => { historyStore.setState({ selected: ["a", "c"] }); });
    const strokes = uplotCalls.filter((c) => c.opts).at(-1)!.opts.series.slice(1).map((x: any) => x.stroke);
    expect(strokes).toEqual([selColor(0), selColor(1)]);
  });
  test("nothing selected says so", () => {
    render(<Overlay />);
    expect(screen.getByText(/select runs/i)).toBeTruthy();
  });
});

describe("a results headline with nulls", () => {
  test("a null ordinary_roll_s shows a dash and the run is still compared", () => {
    const r = mk({}); (r.headline as any).ordinary_roll_s = null;
    historyStore.setState({ runs: [item("a")], results: { a: r }, selected: [] });
    render(<RunTable />);
    expect(screen.getByText("800/s")).toBeTruthy();
    expect(screen.getAllByText("—").length).toBeGreaterThan(0);
  });
  test("a null for the chosen metric leaves the run out of that chart only", () => {
    const r = mk({}); (r.headline as any).published_per_s_median = null;
    historyStore.setState({ runs: [item("a"), item("b")], results: { a: r, b: mk({}) }, selected: [], metric: "published_per_s_median" });
    const n = uplotCalls.length;
    render(<History />);
    const pts = uplotCalls.slice(n).flatMap((c) => (c.opts ? c.data[1] ?? [] : []));
    expect(pts.every((y) => y !== null)).toBe(true);
  });
});

describe("results.json as plan 10 writes it (373237f)", () => {
  test("a null ledger_rows_end shows a dash in the table, keeps the headline, and leaves the run off the volume chart only", () => {
    const r = mk({ workers: 2, med: 1234 }); (r as any).ledger_rows_end = null;
    historyStore.setState({ runs: [item("a"), item("b")], results: { a: r, b: mk({}) }, selected: [] });
    render(<History />);
    const row = screen.getByText("a", { selector: "td" }).closest("tr")!;
    expect(within(row).getByText("1,234/s")).toBeTruthy();
    const rowsCol = screen.getAllByRole("columnheader").map((h) => h.textContent).indexOf("ledger rows (end)");
    expect(row.querySelectorAll("td")[rowsCol]!.textContent).toBe("—");
    expect(screen.queryByText(/no comparison fields/)).toBeNull();
    expect(screen.getAllByRole("button", { name: /^a\b/ })).toHaveLength(1); // workers chart only
    expect(screen.getAllByRole("button", { name: /^b\b/ })).toHaveLength(2);
  });
  test("the full results.json fixture is comparable", async () => {
    const r = await fixture<Results>("runs-id-results.json");
    historyStore.setState({ runs: [item("20261209T101500Z-smoke")], results: { "20261209T101500Z-smoke": r }, selected: [] });
    render(<RunTable />);
    const row = screen.getByText("20261209T101500Z-smoke").closest("tr")!;
    expect(within(row).getByText("48,210")).toBeTruthy();
  });
});

describe("GET /runs lists the current run with its live state (3c7bfe5)", () => {
  test("the live run's row shows dashes, is not charted and is not counted as left out; its results are not fetched", () => {
    const spy = spyOn(harness, "results");
    historyStore.setState({ runs: [item("live", "running"), item("a")], results: { a: mk({}) }, selected: [] });
    render(<History />);
    const row = screen.getByText("live", { selector: "td" }).closest("tr")!;
    expect(within(row).getAllByText("—").length).toBeGreaterThanOrEqual(10);
    expect(within(row).getByText("running")).toBeTruthy();
    expect(screen.queryByText(/no comparison fields/)).toBeNull();
    expect(screen.queryAllByRole("button", { name: /^live\b/ })).toHaveLength(0);
    expect(spy).not.toHaveBeenCalledWith("live");
  });
});

describe("the results cache", () => {
  test("results(id) is fetched once per id across re-renders and re-selections", async () => {
    const r = await fixture<Results>("runs-id-results.json");
    const spy = spyOn(harness, "results").mockResolvedValue(r);
    spyOn(harness, "runs").mockResolvedValue([item("x"), item("y")]);
    const store = createHistoryStore({ runs: () => harness.runs(), results: (id) => harness.results(id) });
    await store.getState().loadResults("x");
    await Promise.all([store.getState().loadResults("x"), store.getState().loadResults("y")]);
    store.getState().select("x"); store.getState().select("x"); store.getState().select("x");
    await store.getState().loadResults("x");
    expect(spy).toHaveBeenCalledTimes(2);
  });
  test("History fetches each ended run's results once even when rendered again", async () => {
    const spy = spyOn(harness, "results").mockResolvedValue(mk({}));
    spyOn(harness, "runs").mockResolvedValue([item("x"), item("y")]);
    const { rerender, unmount } = render(<History />);
    await act(async () => { await new Promise((r) => setTimeout(r, 20)); });
    rerender(<History />);
    unmount();
    render(<History />);
    await act(async () => { await new Promise((r) => setTimeout(r, 20)); });
    fireEvent.click(await screen.findByRole("checkbox", { name: /x/ }));
    expect(spy).toHaveBeenCalledTimes(2);
  });
});
