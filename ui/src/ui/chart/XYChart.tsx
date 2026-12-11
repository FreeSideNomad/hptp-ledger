import { frac, scaleOf, type ScaleKind } from "./axes";

/** `cross`: a point not measured as such (a grey cross, off the series line). */
export interface XYPoint { x: number; y: number; hollow?: boolean; faded?: boolean; cross?: boolean; title?: string; onClick?: () => void }
export interface XYSeries { id: string; label: string; color: string; dashed?: boolean; points: XYPoint[] }
export interface XYChartProps {
  title: string; xLabel: string; yLabel: string; xScale: ScaleKind; yScale: ScaleKind;
  series: XYSeries[]; formatX: (n: number) => string; formatY: (n: number) => string;
  vlines?: Array<{ x: number; label: string; color: string }>;
  /** The dashed y = x line (throughput against offered). */
  ideal?: boolean;
  /** Fewer than 2 distinct x values: this text instead of a plot (the single-x rule). */
  emptyText: string;
}

/** The distinct x values over all series: a chart needs 2 at least (the single-x rule). */
export function distinctX(series: XYSeries[]): number {
  return new Set(series.flatMap((s) => s.points.map((p) => p.x))).size;
}

const W = 560, H = 280, L = 64, R = 16, T = 16, B = 44;
const PW = W - L - R, PH = H - T - B;

/** A hand-written SVG XY chart: markers joined by a line per series, ticks, an optional y = x and vertical marks. */
export function XYChart(p: XYChartProps) {
  if (distinctX(p.series) < 2) {
    return (
      <figure className="xy-chart" aria-label={p.title}>
        <figcaption className="cap">{p.title}</figcaption>
        <div className="hint xy-empty">{p.emptyText}</div>
      </figure>
    );
  }
  const pts = p.series.flatMap((s) => s.points);
  const ys = pts.map((q) => q.y).filter((y) => p.yScale !== "log10" || y > 0);
  const xs = [...pts.map((q) => q.x), ...(p.vlines ?? []).map((v) => v.x)];
  // with y = x the two axes share one range, so the ideal line is the diagonal
  const xsc = scaleOf(p.xScale, p.ideal ? [...xs, ...ys] : xs);
  const ysc = scaleOf(p.yScale, p.ideal ? [...xs, ...ys] : ys);
  const px = (x: number) => L + frac(xsc, x) * PW;
  const py = (y: number) => T + (1 - frac(ysc, y)) * PH;
  const shown = (q: XYPoint) => p.yScale !== "log10" || q.y > 0;
  return (
    <figure className="xy-chart" aria-label={p.title}>
      <figcaption className="cap">{p.title}</figcaption>
      <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`${p.title}: ${p.yLabel} against ${p.xLabel}`}>
        {ysc.ticks.map((t) => (
          <g key={`y${t}`} className="tick y-tick" data-v={t}>
            <line x1={L} x2={W - R} y1={py(t)} y2={py(t)} stroke="#23234a" />
            <text x={L - 6} y={py(t) + 4} textAnchor="end" fill="#9a9fcc" fontSize="11">{p.formatY(t)}</text>
          </g>
        ))}
        {xsc.ticks.map((t) => (
          <g key={`x${t}`} className="tick x-tick" data-v={t}>
            <line x1={px(t)} x2={px(t)} y1={T} y2={H - B} stroke="#1a1a3a" />
            <text x={px(t)} y={H - B + 16} textAnchor="middle" fill="#9a9fcc" fontSize="11">{p.formatX(t)}</text>
          </g>
        ))}
        <text x={L + PW / 2} y={H - 6} textAnchor="middle" fill="#9a9fcc" fontSize="11">{p.xLabel}</text>
        <text x={14} y={T + PH / 2} textAnchor="middle" fill="#9a9fcc" fontSize="11" transform={`rotate(-90 14 ${T + PH / 2})`}>{p.yLabel}</text>
        {p.ideal && <line className="ideal" x1={px(0)} y1={py(0)} x2={px(Math.min(xsc.hi, ysc.hi))} y2={py(Math.min(xsc.hi, ysc.hi))} stroke="#6a6f9c" strokeDasharray="4 4" />}
        {(p.vlines ?? []).map((v, i) => (
          <g key={`v${i}`} className="vline" data-label={v.label}>
            <line x1={px(v.x)} x2={px(v.x)} y1={T} y2={H - B} stroke={v.color} strokeDasharray="6 3" />
            <text x={px(v.x) + 4} y={T + 12 + i * 13} fill={v.color} fontSize="11">{v.label}</text>
          </g>
        ))}
        {p.series.map((s) => {
          const ok = s.points.filter(shown).sort((a, b) => a.x - b.x);
          return (
            <g key={s.id} className="series" data-series={s.id}>
              <polyline fill="none" stroke={s.color} strokeWidth={1.5} strokeDasharray={s.dashed ? "4 3" : undefined} points={ok.filter((q) => !q.cross).map((q) => `${px(q.x)},${py(q.y)}`).join(" ")} />
              {ok.map((q, i) => q.cross ? (
                <path key={i} className="pt cross" data-x={q.x} data-y={q.y} stroke="#6a6f9c" strokeWidth={2}
                  d={`M${px(q.x) - 4},${py(q.y) - 4}L${px(q.x) + 4},${py(q.y) + 4}M${px(q.x) - 4},${py(q.y) + 4}L${px(q.x) + 4},${py(q.y) - 4}`}>
                  <title>{q.title ?? `${s.label}: ${p.formatY(q.y)} at ${p.formatX(q.x)} (not measured)`}</title>
                </path>
              ) : (
                <circle key={i} className={`pt${q.hollow ? " hollow" : ""}${q.faded ? " faded" : ""}`} data-x={q.x} data-y={q.y}
                  cx={px(q.x)} cy={py(q.y)} r={4} fill={q.hollow ? "none" : s.color} stroke={s.color} strokeWidth={1.5}
                  opacity={q.faded ? 0.4 : 1} onClick={q.onClick} style={q.onClick ? { cursor: "pointer" } : undefined}>
                  <title>{q.title ?? `${s.label}: ${p.formatY(q.y)} at ${p.formatX(q.x)}`}</title>
                </circle>
              ))}
            </g>
          );
        })}
      </svg>
      <div className="legend-row">
        {p.series.map((s) => <span key={s.id} style={{ color: s.color }}>{s.dashed ? "┅" : "━"} {s.label}</span>)}
      </div>
    </figure>
  );
}
