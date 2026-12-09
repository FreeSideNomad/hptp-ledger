import type { Sample } from "../../prom/queries";

export const DASH = "—";

/** Whole numbers with thousands separators; k, M, B from ten thousand; one decimal under 10. */
export function fmt(n: number | null | undefined): string {
  if (n === null || n === undefined || !Number.isFinite(n)) return DASH;
  const v = Math.max(0, n);
  if (v >= 1e9) return (v / 1e9).toFixed(2) + "B";
  if (v >= 1e6) return (v / 1e6).toFixed(2) + "M";
  if (v >= 1e4) return (v / 1e3).toFixed(1) + "k";
  if (v < 10 && v !== Math.round(v)) return v.toFixed(1);
  return Math.round(v).toLocaleString("en-US");
}
export const fmtRate = (n: number | null | undefined): string => (n === null || n === undefined ? DASH : `${fmt(n)}/s`);
export const fmtMs = (ms: number | null | undefined): string =>
  ms === null || ms === undefined || !Number.isFinite(ms) ? DASH : `${Number(ms.toFixed(1))} ms`;
export const fmtSeconds = (s: number | null | undefined): string =>
  s === null || s === undefined || !Number.isFinite(s) ? DASH : `${Number(s.toFixed(1))} s`;
export const fmtBytes = (n: number | null | undefined): string => {
  if (n === null || n === undefined || !Number.isFinite(n)) return DASH;
  const u = ["B", "KB", "MB", "GB", "TB"];
  let v = Math.max(0, n), i = 0;
  while (v >= 1000 && i < u.length - 1) { v /= 1000; i++; }
  return `${i === 0 ? Math.round(v) : v.toFixed(1)} ${u[i]}`;
};

/** The newest value of a per-second series; null when it is empty or missing. */
export const lastValue = (s: Array<[number, number]> | undefined): number | null => s?.at(-1)?.[1] ?? null;

export type Samples = Sample[] | null | undefined;
/** The sum of a query's samples; null when the query failed or has not answered. */
export const sum = (s: Samples): number | null => (s ? s.reduce((a, x) => a + x.value, 0) : null);
/** The sum of the samples whose `label` is `value`; null when the query failed. */
export const where = (s: Samples, label: string, value: string): number | null =>
  s ? s.filter((x) => x.labels[label] === value).reduce((a, x) => a + x.value, 0) : null;
/** One number per distinct value of `label`. */
export function byLabel(s: Samples, label: string): Map<string, number> {
  const m = new Map<string, number>();
  for (const x of s ?? []) { const k = x.labels[label]; if (k !== undefined) m.set(k, (m.get(k) ?? 0) + x.value); }
  return m;
}
