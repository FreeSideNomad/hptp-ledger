import { useEffect, useMemo, useRef } from "react";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";
import { useRun } from "../../store/run";
import { epochSeconds, type Snapshot } from "../../api/types";
import { fmt } from "./format";

/** The window the chart shows, in seconds. */
const WINDOW_S = 300;
/** The newest buckets of a harness series that are not complete: the current second and the broker-time lag. */
const PARTIAL = 2;

/**
 * [seconds, published/s, queue depth], one point per second. Published/s is the newest snapshot's
 * `published_per_s` series without its last 2 (partial) buckets, so it is continuous. Queue depth
 * is each stored snapshot's `queue.depth` at its second (`Snapshot.at`); null where no snapshot
 * fell in that second, or where the depth was not yet sampled, so uPlot draws a gap.
 */
export function chartData(snaps: Snapshot[]): [number[], Array<number | null>, Array<number | null>] {
  const newest = snaps.at(-1);
  const series = (newest?.throughput.published_per_s ?? []).slice(0, -PARTIAL).slice(-WINDOW_S);
  const depthAt = new Map<number, number | null>();
  for (const s of snaps) depthAt.set(epochSeconds(s.at), s.queue.depth);
  return [series.map(([t]) => t), series.map(([, v]) => v), series.map(([t]) => depthAt.get(t) ?? null)];
}

const axis = { stroke: "#9a9fcc", grid: { stroke: "#23234a", width: 1 }, ticks: { stroke: "#23234a" } };

/** The last 300 s of complete-second published/s (cyan, left) and queue depth (amber dashed, right). */
export function RecentChart() {
  const snaps = useRun((s) => s.snapshots);
  const data = useMemo(() => chartData(snaps), [snaps]);
  const host = useRef<HTMLDivElement>(null);
  const plot = useRef<uPlot | null>(null);
  const latest = useRef(data);
  latest.current = data;

  useEffect(() => {
    if (!host.current) return;
    const width = host.current.clientWidth || 600;
    plot.current = new uPlot({
      width, height: 160,
      legend: { show: false },
      cursor: { show: false },
      scales: { x: { time: true }, y: { range: (_u, _min, max) => [0, Math.max(10, max * 1.1)] }, q: { range: (_u, _min, max) => [0, Math.max(10, max * 1.1)] } },
      axes: [
        { ...axis },
        { ...axis, size: 56, values: (_u, v) => v.map((x) => fmt(x)) },
        { ...axis, scale: "q", side: 1, size: 56, grid: { show: false }, values: (_u, v) => v.map((x) => fmt(x)) },
      ],
      series: [
        {},
        { label: "published/s", scale: "y", stroke: "#00e5ff", width: 2 },
        // snapshots can be seconds apart (the harness is busy at a barrier): join the depth samples
        { label: "queue depth", scale: "q", stroke: "#ffc400", width: 1.5, dash: [4, 4], spanGaps: true, points: { show: true, size: 3 } },
      ],
    }, latest.current, host.current);
    const ro = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(() => {
      if (host.current && plot.current) plot.current.setSize({ width: host.current.clientWidth || 600, height: 160 });
    });
    ro?.observe(host.current);
    return () => { ro?.disconnect(); plot.current?.destroy(); plot.current = null; };
  }, []);

  useEffect(() => { plot.current?.setData(data); }, [data]);

  const last = data[1].at(-1);
  return (
    <section className="card chart-card" aria-label="Recent throughput">
      <div className="cap"><span>published/s and queue depth (last 300 s)</span><span style={{ color: "var(--text-cyan)" }}>{last === undefined ? "—" : fmt(last)}</span></div>
      <div ref={host} role="img" aria-label="published per second and queue depth over the last 300 seconds" />
      <div className="mono-muted"><span style={{ color: "var(--text-cyan)" }}>━</span> published/s (left) <span style={{ color: "var(--text-amber)" }}>┅</span> queue depth (right). Published/s is complete seconds only; queue depth joins the snapshots' samples.</div>
    </section>
  );
}
