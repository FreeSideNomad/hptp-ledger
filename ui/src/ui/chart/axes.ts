// Scales and ticks for the hand-written SVG charts (plan 13).

export type ScaleKind = "linear" | "log10";
export interface Scale { lo: number; hi: number; kind: ScaleKind; ticks: number[] }

/** A step of 1, 2 or 5 × 10^k that cuts `span` into about `n` parts. */
function niceStep(span: number, n: number): number {
  const raw = span / n;
  const p = 10 ** Math.floor(Math.log10(raw));
  const f = raw / p;
  return (f <= 1 ? 1 : f <= 2 ? 2 : f <= 5 ? 5 : 10) * p;
}

/** Linear from 0 (rates and counts start at 0) to a nice value at or above the largest. */
export function linearScale(values: number[], n = 5): Scale {
  const max = Math.max(0, ...values.filter(Number.isFinite));
  if (max <= 0) return { lo: 0, hi: 1, kind: "linear", ticks: [0, 1] };
  const step = niceStep(max, n);
  const hi = Math.ceil(max / step) * step;
  const ticks: number[] = [];
  for (let t = 0; t <= hi + step / 2; t += step) ticks.push(Number(t.toPrecision(12)));
  return { lo: 0, hi, kind: "linear", ticks };
}

/** Log10 from the power of 10 at or below the smallest positive value to the one at or above the largest; ticks are the powers of 10. */
export function logScale(values: number[]): Scale {
  const pos = values.filter((v) => Number.isFinite(v) && v > 0);
  if (pos.length === 0) return { lo: 1, hi: 10, kind: "log10", ticks: [1, 10] };
  let a = Math.floor(Math.log10(Math.min(...pos))), b = Math.ceil(Math.log10(Math.max(...pos)));
  if (b === a) b = a + 1;
  const ticks: number[] = [];
  for (let k = a; k <= b; k++) ticks.push(Number((10 ** k).toPrecision(12)));
  return { lo: 10 ** a, hi: 10 ** b, kind: "log10", ticks };
}

export const scaleOf = (kind: ScaleKind, values: number[]): Scale => (kind === "log10" ? logScale(values) : linearScale(values));

/** Where `v` falls on the scale, 0 to 1 (clamped). */
export function frac(s: Scale, v: number): number {
  const f = s.kind === "log10"
    ? (Math.log10(Math.max(v, s.lo)) - Math.log10(s.lo)) / (Math.log10(s.hi) - Math.log10(s.lo))
    : (v - s.lo) / (s.hi - s.lo);
  return Math.min(1, Math.max(0, f));
}
