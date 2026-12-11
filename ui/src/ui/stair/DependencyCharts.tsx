import type { Staircase, StairStep } from "../../api/types";
import { XYChart, type XYPoint, type XYSeries } from "../chart/XYChart";
import { fmt, fmtMs } from "../live/format";
import { kneeLabel } from "./knee";

export interface StairRun { id: string; label: string; color: string; stair: Staircase; live?: boolean }

/** One step as a point at its offered rate; null `y` is no point. Order-bound steps are hollow, the step under way faded,
 * and a step the harness does not assess (driver lag, or ended incomplete) a grey cross (spec 3.4). */
function pts(r: StairRun, y: (s: StairStep) => number | null, label: string): XYPoint[] {
  return r.stair.steps.flatMap((s) => {
    const v = y(s);
    if (v === null || !Number.isFinite(v)) return [];
    const atKnee = r.stair.knee?.step === s.index ? `knee: ${kneeLabel(r.stair.knee)}` : "";
    const flags = [atKnee, s.order_bound ? "order-bound" : "", s.driver_lag ? "driver lag" : "", !s.complete ? "incomplete" : ""].filter(Boolean).join(", ");
    const underWay = !!r.live && r.stair.current_step === s.index;
    // driver lag at the knee is the host's CPU (judged, not crossed); driver lag alone is not assessed
    const unassessed = (s.driver_lag && !atKnee) || (!s.complete && !underWay);
    return [{ x: s.offered_per_s, y: v, hollow: s.order_bound, faded: underWay, cross: unassessed,
      title: `${r.label} step ${s.index + 1}: ${label} ${fmt(v)} at ${fmt(s.offered_per_s)}/s offered${flags ? ` (${flags})` : ""}` }];
  });
}

/** Throughput and latency against offered load (plan 13): each step one point, the knee a vertical mark. */
export function DependencyCharts({ runs }: { runs: StairRun[] }) {
  const one = runs.length === 1;
  const emptyText = runs.some((r) => r.live) ? "waiting for the second step" : "one step only";
  const knees = runs.flatMap((r) => r.stair.knee ? [{ x: r.stair.steps[r.stair.knee.step]?.offered_per_s ?? 0, label: `${one ? "" : `${r.label} `}knee: ${kneeLabel(r.stair.knee)}`, color: one ? "#ffc400" : r.color }] : []);
  const thr: XYSeries[] = one
    ? [{ id: "decided", label: "decided/s", color: "#00e5ff", points: pts(runs[0]!, (s) => s.decided_per_s_median, "decided/s") },
       { id: "published", label: "published/s", color: "#ff3df2", points: pts(runs[0]!, (s) => s.published_per_s_median, "published/s") }]
    : runs.map((r) => ({ id: r.id, label: r.label, color: r.color, points: pts(r, (s) => s.decided_per_s_median, "decided/s") }));
  const lat = (s: StairStep, k: "p50" | "p90" | "p99") => (s.latency_ms.count > 0 ? s.latency_ms[k] : null);
  const latSeries: XYSeries[] = one
    ? [{ id: "p50", label: "p50", color: "#a6ff00", points: pts(runs[0]!, (s) => lat(s, "p50"), "p50 ms") },
       { id: "p90", label: "p90", color: "#ffc400", points: pts(runs[0]!, (s) => lat(s, "p90"), "p90 ms") },
       { id: "p99", label: "p99", color: "#ff3df2", points: pts(runs[0]!, (s) => lat(s, "p99"), "p99 ms") }]
    : runs.map((r) => ({ id: r.id, label: `${r.label} p99`, color: r.color, points: pts(r, (s) => lat(s, "p99"), "p99 ms") }));
  return (
    <div className="dependency-charts">
      <XYChart title="Throughput vs offered load" xLabel="offered TPS" yLabel="decided/s" xScale="linear" yScale="linear"
        series={thr} formatX={fmt} formatY={fmt} vlines={knees} ideal emptyText={emptyText} />
      <XYChart title="Latency vs offered load" xLabel="offered TPS" yLabel="answer latency (ms)" xScale="linear" yScale="log10"
        series={latSeries} formatX={fmt} formatY={(n) => fmtMs(n).replace(" ms", "")} vlines={knees} emptyText={emptyText} />
    </div>
  );
}
