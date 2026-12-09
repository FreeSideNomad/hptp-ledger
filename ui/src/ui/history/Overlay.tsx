import { useEffect, useMemo, useRef } from "react";
import uPlot from "uplot";
import "uplot/dist/uPlot.min.css";
import { MAX_SELECTED, useHistory } from "../../store/history";
import { hasCompareFields, intakeSeries, selColor } from "./groups";
import { fmt } from "../live/format";

const axis = { stroke: "#9a9fcc", grid: { stroke: "#23234a", width: 1 }, ticks: { stroke: "#23234a" } };

/**
 * [seconds of intake, one array per run]. The runs share the x axis 0..longest-1; a shorter run
 * is padded with nulls.
 */
export function overlayData(series: Array<Array<[number, number]>>): Array<number[] | Array<number | null>> {
  const n = Math.max(0, ...series.map((s) => s.length));
  const xs = Array.from({ length: n }, (_, i) => i);
  return [xs, ...series.map((s) => xs.map((i) => s[i]?.[1] ?? null))];
}

/** The selected runs' published/s over their full-volume seconds (at most six runs), one uPlot line each. */
export function Overlay() {
  const selected = useHistory((s) => s.selected).slice(0, MAX_SELECTED);
  const results = useHistory((s) => s.results);
  const ids = selected.filter((id) => hasCompareFields(results[id]));
  const colorOf = (id: string) => selColor(selected.indexOf(id));
  const key = ids.join(",");
  const selKey = selected.join(","); // the colours depend on the whole selection
  const data = useMemo(
    () => overlayData(ids.map((id) => intakeSeries(results[id]!.published_per_s))),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [key, results],
  );
  const host = useRef<HTMLDivElement>(null);
  const plot = useRef<uPlot | null>(null);
  const latest = useRef(data);
  latest.current = data;

  useEffect(() => {
    if (!host.current || ids.length === 0) return;
    const width = host.current.clientWidth || 600;
    plot.current = new uPlot({
      width, height: 180,
      legend: { show: false },
      cursor: { show: false },
      scales: { x: { time: false }, y: { range: (_u, _min, max) => [0, Math.max(10, max * 1.1)] } },
      axes: [{ ...axis }, { ...axis, size: 56, values: (_u, v) => v.map((x) => fmt(x)) }],
      series: [{}, ...ids.map((id) => ({ label: id, stroke: colorOf(id), width: 1.6, spanGaps: false }))],
    }, latest.current as uPlot.AlignedData, host.current);
    const ro = typeof ResizeObserver === "undefined" ? null : new ResizeObserver(() => {
      if (host.current && plot.current) plot.current.setSize({ width: host.current.clientWidth || 600, height: 180 });
    });
    ro?.observe(host.current);
    return () => { ro?.disconnect(); plot.current?.destroy(); plot.current = null; };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [key, selKey]);

  return (
    <section className="card chart-card" aria-label="Selected runs over time">
      <div className="cap"><span>Selected runs over time</span><span>published/s, full-volume seconds of intake</span></div>
      {ids.length === 0
        ? <div className="empty">select runs in the table or on a chart</div>
        : <div ref={host} role="img" aria-label="published per second of the selected runs over seconds of intake" />}
      <div className="legend-row">
        {selected.map((id) => ids.includes(id)
          ? <span key={id} style={{ color: colorOf(id) }}>━ {id}</span>
          : <span key={id} style={{ color: colorOf(id), opacity: 0.6 }}>{id} · no series</span>)}
      </div>
      <div className="mono-muted">Barriers and idle days (more than 30 s of zero) are left out.</div>
    </section>
  );
}
