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

/**
 * The rate of a harness per-second series: the mean of the 5 complete seconds before its newest 2
 * buckets. The newest bucket is the current, partial second; published/s is bucketed by broker
 * time, which lags a second or two behind. Zeros inside the window (simulated-day barriers) count.
 * Fewer than 5 complete seconds average what there is; none at all is null.
 */
export function recentRate(s: Array<[number, number]> | undefined): number | null {
  const w = (s ?? []).slice(0, -2).slice(-5);
  return w.length === 0 ? null : w.reduce((a, x) => a + x[1], 0) / w.length;
}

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

/** The batch queue's colour thresholds, for its open partitions (the diagram's node) and its
 *  messages (the queue-depth KPI): a batch has at most 64 partitions, each one message
 *  (crates/intake `PARTITIONS`), so amber above 2 batches' worth in flight (128) and magenta
 *  above 8 (512). */
export const BATCH_PARTITIONS = 64;
export const QUEUE_AMBER = 2 * BATCH_PARTITIONS;
export const QUEUE_MAGENTA = 8 * BATCH_PARTITIONS;
/** A queue figure's colour token (`cyan`, `amber` or `magenta`) by those thresholds. */
export const queueLevel = (n: number | null): "cyan" | "amber" | "magenta" =>
  n !== null && n > QUEUE_MAGENTA ? "magenta" : n !== null && n > QUEUE_AMBER ? "amber" : "cyan";

/** The reason with the most samples' value (the top failure reason), or null. */
export function topLabel(s: Samples, label: string): string | null {
  let best: { k: string; v: number } | null = null;
  for (const [k, v] of byLabel(s, label)) if (v > 0 && (best === null || v > best.v)) best = { k, v };
  return best?.k ?? null;
}
