import { GROUP_COLORS, selColor } from "./groups";
import { fmt } from "../live/format";

export interface ScatterPoint { id: string; label: string; x: number; y: number; group: string; groupLabel?: string }

export interface ScatterProps {
  title: string;
  xLabel: string;
  yLabel: string;
  /** log2 for workers, linear for ledger rows */
  xScale: "log2" | "linear";
  points: ScatterPoint[];
  format: (y: number) => string;
  /** Selected run ids, in selection order (they give the dots their colours). */
  selected: string[];
  onSelect: (id: string) => void;
}

const PAD = 0.5; // log2 units of padding either side of the workers axis

/** Hand-written SVG scatter: dots are buttons; a polyline joins the points of a group of two or more. */
export function ScatterChart(p: ScatterProps) {
  const xs = p.points.map((q) => q.x);
  const tx = (x: number) => (p.xScale === "log2" ? Math.log2(x) : x);
  const none = xs.length === 0;
  const lo = none ? 0 : p.xScale === "log2" ? Math.min(...xs.map(tx)) - PAD : 0;
  const hi = none ? 1 : p.xScale === "log2" ? Math.max(...xs.map(tx)) + PAD : Math.max(...xs) * 1.05;
  const xPct = (x: number) => (hi > lo ? ((tx(x) - lo) / (hi - lo)) * 100 : 50);
  const yMax = Math.max(1, ...p.points.map((q) => q.y)) * 1.1;
  const yPct = (y: number) => (y / yMax) * 100;

  const groups = new Map<string, ScatterPoint[]>();
  for (const q of p.points) groups.set(q.group, [...(groups.get(q.group) ?? []), q]);
  const groupIdx = new Map([...groups.keys()].map((g, i) => [g, i] as const));
  const gColor = (g: string) => GROUP_COLORS[(groupIdx.get(g) ?? 0) % GROUP_COLORS.length]!;

  const xTicks = p.xScale === "log2"
    ? [...new Set(xs)].sort((a, b) => a - b).map((x) => ({ pct: xPct(x), label: fmt(x) }))
    : [0, 0.25, 0.5, 0.75, 1].map((f) => ({ pct: f * 100, label: fmt(f * hi) }));
  const lines = [...groups].filter(([, g]) => g.length >= 2);
  const yTicks = [0, 0.25, 0.5, 0.75, 1].map((f) => ({ p: f * 100, label: p.format(f * yMax) }));

  return (
    <section className="card scatter" aria-label={p.title}>
      <div className="cap"><span>{p.title}</span><span>{p.yLabel}</span></div>
      <div className="plot">
        {yTicks.map((t) => (
          <div key={t.p}>
            <div className="grid" style={{ bottom: `${t.p}%` }} />
            <div className="ytick" style={{ bottom: `${t.p}%` }}>{t.label}</div>
          </div>
        ))}
        {xTicks.map((t) => (
          <div key={t.pct} className="xtick" style={{ left: `${t.pct}%` }}>{t.label}</div>
        ))}
        <svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true" className="lines">
          {lines.map(([name, g]) => (
            <polyline key={name} data-group={name} vectorEffect="non-scaling-stroke"
              points={[...g].sort((a, b) => a.x - b.x).map((q) => `${xPct(q.x)},${100 - yPct(q.y)}`).join(" ")}
              style={{ fill: "none", stroke: gColor(name), strokeWidth: 2, opacity: 0.7 }} />
          ))}
        </svg>
        {p.points.map((q) => {
          const si = p.selected.indexOf(q.id);
          const color = si >= 0 ? selColor(si) : gColor(q.group);
          const name = `${q.label}: ${p.yLabel} ${p.format(q.y)}, ${p.xLabel} ${fmt(q.x)}`;
          return (
            <button key={q.id} type="button" className="dot" aria-pressed={si >= 0}
              aria-label={name} title={name}
              onClick={() => p.onSelect(q.id)}
              style={{ left: `${xPct(q.x)}%`, bottom: `${yPct(q.y)}%`, borderColor: color, background: si >= 0 ? color : "var(--panel)", boxShadow: si >= 0 ? `0 0 8px ${color}` : "none" }} />
          );
        })}
        <div className="xlabel">{p.xLabel} →</div>
      </div>
      {/* every group: ━ for a line, ● for a group of one run (no line to name) */}
      <div className="legend-row" aria-label="groups">
        {[...groups].map(([name, g]) => (
          <span key={name} style={{ color: gColor(name) }}>{g.length >= 2 ? "━" : "●"} {g[0]!.groupLabel ?? name}</span>
        ))}
      </div>
    </section>
  );
}
