import { workerShape, type Results, type Series } from "../../api/types";
import { fmt, fmtMs } from "../live/format";

export type Axis = "workers" | "volume";

/** What the comparison needs of a run: its parameters and whether metrics were on. */
export type Comparable = Pick<Results, "params" | "metrics">;

/**
 * The key two runs share when they may be joined by a line (spec, "Comparable group").
 * workers axis: profile, accounts, k (commands per account per day), shape, metrics on, worker containers.
 * volume axis: profile, workers (per container), shape, metrics on, worker containers.
 * The workers axis plots workers in all, so 4 containers × 4 and 1 × 16 sit at one x on two lines.
 */
export function comparableKey(run: Comparable, axis: Axis): string {
  const p = run.params;
  const { containers } = workerShape(p);
  const parts = axis === "workers"
    ? [p.profile, p.accounts, p.commands_per_day, JSON.stringify(p.shape), run.metrics.on, containers]
    : [p.profile, p.workers, JSON.stringify(p.shape), run.metrics.on, containers];
  return parts.join("|");
}

const isNum = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);

/** True when results carry every field the comparison uses (plan 10b ask 3). */
export function hasCompareFields(r: Results | undefined): r is Results {
  return !!r && isNum(r.params?.workers) && isNum(r.params?.accounts) && isNum(r.params?.commands_per_day)
    && !!r.params?.shape && (r.ledger_rows_end === null || isNum(r.ledger_rows_end)) && typeof r.metrics?.on === "boolean"
    && !!r.headline && Array.isArray(r.published_per_s); // headline fields may be null (a short or stopped run)
}

export interface MetricDef { key: "published_per_s_median" | "published_per_s_p5" | "accept_p99_ms" | "publish_p99_ms"; label: string; format: (n: number) => string }
export const METRICS: readonly MetricDef[] = [
  { key: "published_per_s_median", label: "median published/s", format: (n) => `${fmt(n)}/s` },
  { key: "published_per_s_p5", label: "p5 published/s", format: (n) => `${fmt(n)}/s` },
  { key: "accept_p99_ms", label: "p99 accept (ms)", format: fmtMs },
  { key: "publish_p99_ms", label: "p99 publish (ms)", format: fmtMs },
];
export const metricDef = (key: string): MetricDef => METRICS.find((m) => m.key === key) ?? METRICS[0]!;

/** A run of zero seconds longer than this is a barrier or an idle day, not intake. */
export const IDLE_ZERO_S = 30;

/**
 * The series of a run's full-volume stretches on one axis of "seconds of intake".
 * The recorded series is wall-clock seconds and does not say which simulated day a second
 * belongs to, so full volume is read off the data: a stretch of consecutive zero seconds
 * (or a hole in the timestamps) longer than IDLE_ZERO_S is a barrier or an idle day and is
 * dropped; shorter zero stretches stay. The remaining points are concatenated and
 * numbered 0, 1, 2 ... (one per second of intake).
 */
export function intakeSeries(series: Series): Array<[number, number]> {
  const kept: number[] = [];
  let zeros: number[] = []; // values of the current zero stretch
  let prevT: number | null = null;
  const flushZeros = () => {
    if (zeros.length <= IDLE_ZERO_S) kept.push(...zeros); // one point per second
    zeros = [];
  };
  for (const [t, v] of series) {
    if (prevT !== null && t - prevT > IDLE_ZERO_S) flushZeros(); // a hole that long ends the stretch and is dropped
    if (v === 0) {
      zeros.push(0);
    } else {
      flushZeros();
      kept.push(v);
    }
    prevT = t;
  }
  flushZeros();
  return kept.map((v, i) => [i, v]);
}

/** Colours of the selected runs, in selection order (the demo's palette). */
export const SEL_COLORS = ["#00e5ff", "#ff2fd0", "#a6ff00", "#ffc400", "#b388ff", "#ff6b3d"] as const;
/** The one colour function: keyed on the run's index in the full `selected` list. */
export const selColor = (index: number): string => SEL_COLORS[index % SEL_COLORS.length]!;

const shapeText = (shape: Results["params"]["shape"]): string => {
  const s = shape as { closed?: { c: number }; open?: { rate: number } };
  return s.closed ? `closed ${s.closed.c}` : s.open ? `open ${s.open.rate}/s` : JSON.stringify(shape);
};

/** Reader-facing name of a comparable group: the parts of comparableKey, in words. */
export function groupLabel(run: Comparable, axis: Axis): string {
  const p = run.params;
  const metrics = `metrics ${run.metrics.on ? "on" : "off"}`;
  const { containers } = workerShape(p);
  const ctr = containers === 1 ? [] : [`${containers} containers`]; // one container reads as before
  return (axis === "workers"
    ? [p.profile, `${fmt(p.accounts)} acc`, `k${p.commands_per_day}`, shapeText(p.shape), metrics, ...ctr]
    : [p.profile, `W${p.workers}`, shapeText(p.shape), metrics, ...ctr]).join(" · ");
}
/** Colour of a dot that is in no selection: its group's. */
export const GROUP_COLORS = ["#6f78c8", "#c88f6f", "#6fc8a2", "#c86fb0", "#a2c86f"] as const;
