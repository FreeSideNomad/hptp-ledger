import { useEffect, useMemo, useRef } from "react";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";
import { useRun } from "../../store/run";
import { decidedSeries, epochSeconds, type Snapshot } from "../../api/types";
import { offeredAt } from "../../stair/plan";
import { fmt } from "./format";

/** The window the chart shows, in seconds. */
const WINDOW_S = 300;
/** The newest buckets of a harness series that are not complete: the current second and the broker-time lag. */
const PARTIAL = 2;

type Col = Array<number | null>;
/** [seconds, decided/s, published/s, queue depth, offered/s]. */
export type ChartData = [number[], Col, Col, Col, Col];

/**
 * One point per second over the newest snapshot's decided/s series without its last 2 (partial)
 * buckets, so it is continuous. Published/s is that snapshot's series at the same seconds (null
 * where it has none yet). Queue depth is each stored snapshot's `queue.depth` at its second
 * (`Snapshot.at`), null where none fell, and all null unless one is above 0. Offered/s is the staircase plan's rate at each second,
 * null outside the stair or when the run is not a staircase.
 */
export function chartData(snaps: Snapshot[]): ChartData {
  const newest = snaps.at(-1);
  if (!newest) return [[], [], [], [], []];
  const series = decidedSeries(newest).slice(0, -PARTIAL).slice(-WINDOW_S);
  const xs = series.map(([t]) => t);
  const pub = new Map(newest.throughput.published_per_s.slice(0, -PARTIAL));
  const depthAt = new Map<number, number | null>();
  for (const s of snaps) depthAt.set(epochSeconds(s.at), s.queue.depth);
  const stair = newest.staircase;
  const depth = xs.map((t) => depthAt.get(t) ?? null);
  return [
    xs,
    series.map(([, v]) => v),
    xs.map((t) => pub.get(t) ?? null),
    // mechanism A leaves the queue at 0: no line unless a sample in the window is above 0
    depth.some((v) => v !== null && v > 0) ? depth : depth.map(() => null),
    xs.map((t) => (stair ? offeredAt(stair.plan, stair.start_ms, t) : null)),
  ];
}

/** Queue depth has something to show: `chartData` keeps it only when a sample is above 0. */
export const hasQueue = (d: ChartData): boolean => d[3].some((v) => v !== null);

const axis = { stroke: "#9a9fcc", grid: { stroke: "#23234a", width: 1 }, ticks: { stroke: "#23234a" } };

/** The last 300 s of complete-second decided/s (cyan), published/s (magenta), the plan's offered/s (white, staircase runs) and queue depth (amber dashed, right, only when above 0). */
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
        { label: "decided/s", scale: "y", stroke: "#00e5ff", width: 2 },
        { label: "published/s", scale: "y", stroke: "#ff3df2", width: 1.5 },
        // snapshots can be seconds apart (the harness is busy at a barrier): join the depth samples
        { label: "queue depth", scale: "q", stroke: "#ffc400", width: 1.5, dash: [4, 4], spanGaps: true, points: { show: true, size: 3 } },
        { label: "offered/s", scale: "y", stroke: "#ffffff", width: 1, paths: uPlot.paths?.stepped?.({ align: 1 }) },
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
  const queue = hasQueue(data), offered = data[4].some((v) => v !== null);
  return (
    <section className="card chart-card" aria-label="Recent throughput">
      <div className="cap"><span>decided/s{offered ? ", offered/s" : ""} and published/s (last 300 s)</span><span style={{ color: "var(--text-cyan)" }}>{last === undefined ? "—" : fmt(last)}</span></div>
      <div ref={host} role="img" aria-label="decided and published per second over the last 300 seconds" />
      <div className="mono-muted">
        <span style={{ color: "var(--text-cyan)" }}>━</span> decided/s <span style={{ color: "var(--text-magenta)" }}>━</span> published/s
        {offered ? <> <span>━</span> offered/s (the staircase plan)</> : null}
        {queue ? <> <span style={{ color: "var(--text-amber)" }}>┅</span> queue depth (right)</> : null}. Complete seconds only.
      </div>
    </section>
  );
}
