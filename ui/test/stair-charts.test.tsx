import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { cleanup, render, within } from "@testing-library/react";
import type { Results, Staircase } from "../src/api/types";
import { DependencyCharts } from "../src/ui/stair/DependencyCharts";
import { StepTable } from "../src/ui/stair/StepTable";
import { XYChart, distinctX } from "../src/ui/chart/XYChart";
import { linearScale, logScale } from "../src/ui/chart/axes";
import { fixture } from "./fixtures";

let st: Staircase;
beforeEach(async () => { st = (await fixture<Results>("results-staircase.json")).staircase!; });
afterEach(cleanup);

const chart = (c: HTMLElement, title: string) => c.querySelector<HTMLElement>(`figure[aria-label="${title}"]`)!;

describe("DependencyCharts", () => {
  test("each step is one point at its offered rate", () => {
    const { container } = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: st }]} />);
    const dec = [...chart(container, "Throughput vs offered load").querySelectorAll('[data-series="decided"] circle')];
    expect(dec.map((c) => Number(c.getAttribute("data-x")))).toEqual([200, 400, 600, 800]);
    expect(dec.map((c) => Number(c.getAttribute("data-y")))).toEqual([199, 398, 560, 580]);
    const p99 = [...chart(container, "Latency vs offered load").querySelectorAll('[data-series="p99"] circle')];
    expect(p99.map((c) => Number(c.getAttribute("data-y")))).toEqual([8, 9.5, 40, 120]);
  });
  test("the knee is a vertical mark with its reason, at the knee step's offered rate", () => {
    const { container } = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: st }]} />);
    const v = chart(container, "Throughput vs offered load").querySelector(".vline")!;
    expect(v.getAttribute("data-label")).toBe("knee: throughput");
  });
  test("an order-bound step is a hollow marker", () => {
    const { container } = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: st }]} />);
    const dec = [...chart(container, "Throughput vs offered load").querySelectorAll('[data-series="decided"] circle')];
    expect(dec.map((c) => c.classList.contains("hollow"))).toEqual([false, false, false, true]);
  });
  test("a step not assessed (driver lag, or ended incomplete) is a grey cross off the line; the step under way is faded", () => {
    const steps = st.steps.map((s, i) => ({ ...s, driver_lag: i === 1, complete: i !== 3 }));
    const { container } = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: { ...st, steps } }]} />);
    const dec = chart(container, "Throughput vs offered load").querySelector('[data-series="decided"]')!;
    expect([...dec.querySelectorAll(".cross")].map((c) => Number(c.getAttribute("data-x")))).toEqual([400, 800]);
    expect([...dec.querySelectorAll("circle")].map((c) => Number(c.getAttribute("data-x")))).toEqual([200, 600]);
    expect(dec.querySelector("polyline")!.getAttribute("points")!.split(" ").length).toBe(2);
    cleanup();
    const live = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", live: true, stair: { ...st, steps, current_step: 3 } }]} />);
    const d2 = chart(live.container, "Throughput vs offered load").querySelector('[data-series="decided"]')!;
    expect([...d2.querySelectorAll(".cross")].map((c) => Number(c.getAttribute("data-x")))).toEqual([400]);
    expect(d2.querySelector("circle.faded")!.getAttribute("data-x")).toBe("800");
  });
  test("a knee where the driver lagged too says host CPU saturated, and its point is judged, not crossed", () => {
    const steps = st.steps.map((s, i) => ({ ...s, driver_lag: i >= 2 }));
    const stair = { ...st, steps, knee: { step: 2, reason: "throughput" as const, host_cpu: true } };
    const { container, getByLabelText } = render(<><DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair }]} /><StepTable stair={stair} /></>);
    const thr = chart(container, "Throughput vs offered load");
    expect(thr.querySelector(".vline")!.getAttribute("data-label")).toBe("knee: throughput · host CPU saturated");
    const dec = thr.querySelector('[data-series="decided"]')!;
    // step 3 (the knee) is a point with the label; step 4, driver lag past the knee, is not assessed
    expect([...dec.querySelectorAll("circle")].map((c) => c.getAttribute("data-x"))).toEqual(["200", "400", "600"]);
    expect(dec.querySelector('circle[data-x="600"] title')!.textContent).toContain("knee: throughput · host CPU saturated");
    expect([...dec.querySelectorAll(".cross")].map((c) => c.getAttribute("data-x"))).toEqual(["800"]);
    expect(getByLabelText("step 3").textContent).toContain("knee (throughput · host CPU saturated)");
  });
  test("the throughput chart has the y = x line; latency does not", () => {
    const { container } = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: st }]} />);
    expect(chart(container, "Throughput vs offered load").querySelector(".ideal")).toBeTruthy();
    expect(chart(container, "Latency vs offered load").querySelector(".ideal")).toBeNull();
  });
  test("the latency axis is log10: its ticks are powers of 10", () => {
    const { container } = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: st }]} />);
    const ticks = [...chart(container, "Latency vs offered load").querySelectorAll(".y-tick")].map((t) => Number(t.getAttribute("data-v")));
    expect(ticks).toEqual([1, 10, 100, 1000]);
  });
  test("a single step is the empty text, not a plot (the single-x rule); live it waits for the second", () => {
    const one = { ...st, steps: st.steps.slice(0, 1), knee: null };
    const r = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: one }]} />);
    expect(r.getAllByText("one step only").length).toBe(2);
    expect(r.container.querySelector("svg")).toBeNull();
    cleanup();
    const live = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: { ...one, current_step: 0 }, live: true }]} />);
    expect(live.getAllByText("waiting for the second step").length).toBe(2);
  });
  test("the step under way is faded live", () => {
    const { container } = render(<DependencyCharts runs={[{ id: "r", label: "r", color: "#0ff", stair: { ...st, current_step: 3 }, live: true }]} />);
    const dec = [...chart(container, "Throughput vs offered load").querySelectorAll('[data-series="decided"] circle')];
    expect(dec.map((c) => c.classList.contains("faded"))).toEqual([false, false, false, true]);
  });
  test("several runs: one decided series and one p99 series per run, in its colour", () => {
    const { container } = render(<DependencyCharts runs={[{ id: "a", label: "1k", color: "#0ff", stair: st }, { id: "b", label: "10k", color: "#f0f", stair: st }]} />);
    expect(chart(container, "Throughput vs offered load").querySelectorAll(".series").length).toBe(2);
    expect(chart(container, "Latency vs offered load").querySelector('[data-series="b"] polyline')!.getAttribute("stroke")).toBe("#f0f");
  });
});

describe("XYChart and axes", () => {
  test("distinctX counts x values over all series", () => {
    expect(distinctX([{ id: "a", label: "a", color: "", points: [{ x: 1, y: 1 }, { x: 1, y: 2 }] }, { id: "b", label: "b", color: "", points: [{ x: 1, y: 3 }] }])).toBe(1);
  });
  test("one distinct x renders the empty text", () => {
    const r = render(<XYChart title="t" xLabel="x" yLabel="y" xScale="linear" yScale="linear" formatX={String} formatY={String} emptyText="nothing to compare"
      series={[{ id: "a", label: "a", color: "#fff", points: [{ x: 5, y: 1 }] }]} />);
    expect(r.getByText("nothing to compare")).toBeTruthy();
  });
  test("scales: linear from 0 to a nice top, log10 between powers of 10", () => {
    expect(linearScale([0, 580]).ticks).toEqual([0, 200, 400, 600]);
    expect(linearScale([0, 4000]).ticks).toEqual([0, 1000, 2000, 3000, 4000]);
    expect(logScale([8, 120]).ticks).toEqual([1, 10, 100, 1000]);
    expect(logScale([10]).ticks).toEqual([10, 100]);
  });
});

describe("StepTable", () => {
  test("one row per step plus the tail; the knee row is marked", () => {
    const r = render(<StepTable stair={st} />);
    expect(r.getAllByRole("row").length).toBe(1 + st.steps.length + 1);
    const knee = r.getByRole("row", { name: "step 3" });
    expect(knee.className).toBe("knee");
    expect(knee.textContent).toContain("knee (throughput)");
    expect(within(r.getByRole("row", { name: "step 4" })).getByText(/order-bound/)).toBeTruthy();
    expect(r.getByRole("row", { name: "tail" })).toBeTruthy();
  });
});
