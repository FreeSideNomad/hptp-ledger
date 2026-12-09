import { useEffect, useMemo, useRef } from "react";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";
import { useRun } from "../../store/run";
import type { Snapshot } from "../../api/types";
import { fmt } from "./format";

const epoch = (at: number | string): number => (typeof at === "number" ? at : Date.parse(at) / 1000);

/** A gap of more than this many seconds between two snapshots is drawn as a gap. */
const GAP_S = 2;

/**
 * [seconds, published/s, queue depth] for the stored snapshots, one point per second. Where more
 * than 2 s pass between two snapshots a null point follows the earlier one, so uPlot draws a gap.
 */
export function chartData(snaps: Snapshot[]): [number[], Array<number | null>, Array<number | null>] {
  const xs: number[] = [], pub: Array<number | null> = [], depth: Array<number | null> = [];
  for (const s of snaps) {
    const p = s.throughput.published_per_s.at(-1);
    const x = p ? p[0] : epoch(s.at);
    const prev = xs[xs.length - 1];
    if (prev !== undefined && x <= prev) continue; // one point per second, in order
    if (prev !== undefined && x - prev > GAP_S) { xs.push(prev + 1); pub.push(null); depth.push(null); }
    xs.push(x); pub.push(p ? p[1] : 0); depth.push(s.queue.depth);
  }
  return [xs, pub, depth];
}

const axis = { stroke: "#9a9fcc", grid: { stroke: "#23234a", width: 1 }, ticks: { stroke: "#23234a" } };

/** The last 300 s of published/s (cyan, left) and queue depth (amber dashed, right). */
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
        { label: "queue depth", scale: "q", stroke: "#ffc400", width: 1.5, dash: [4, 4] },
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
      <div className="mono-muted"><span style={{ color: "var(--text-cyan)" }}>━</span> published/s (left) <span style={{ color: "var(--text-amber)" }}>┅</span> queue depth (right). Gaps are seconds with no snapshot.</div>
    </section>
  );
}
