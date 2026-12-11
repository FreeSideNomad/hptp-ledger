import { shapeText, stairOf, workerShape, type ProfileReport, type Results, type Series } from "../../api/types";
import { fmt, fmtMs } from "../live/format";

export type Axis = "workers" | "volume";

/** What the comparison needs of a run: its parameters and whether metrics were on. */
export type Comparable = Pick<Results, "params" | "metrics" | "commits">;

/**
 * The key two runs share when they may be joined by a line (spec, "Comparable group").
 * workers axis: profile, accounts, k (commands per account per day), shape, metrics on, worker containers.
 * volume axis: profile, workers (per container), shape, metrics on, worker containers.
 * The workers axis plots workers in all, so 4 containers × 4 and 1 × 16 sit at one x on two lines.
 * Both add the profiling experiments' switches: api_replicas, api_db_connections and
 * prepared_statements (results written before them ran 1, 1, off; a deployed run now defaults to 1, 8, on).
 * Both end with the commit the run's image was built from (`commits.image`), so that two candidates
 * of one shape (sync-posting's A and B) are never one series. Runs without one share "".
 */
export function comparableKey(run: Comparable, axis: Axis): string {
  const p = run.params;
  const { containers } = workerShape(p);
  const parts = axis === "workers"
    ? [p.profile, p.accounts, p.commands_per_day, JSON.stringify(p.shape), run.metrics.on, containers]
    : [p.profile, p.workers, JSON.stringify(p.shape), run.metrics.on, containers];
  return [...parts, ...switches(run), image(run)].join("|");
}

const image = (run: Comparable): string => run.commits?.image ?? "";

const switches = (run: Comparable): [number, number, boolean] =>
  [run.params.api_replicas ?? 1, run.params.api_db_connections ?? 1, run.params.prepared_statements ?? false];

const isNum = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);

/** True when results carry every field the comparison uses (plan 10b ask 3). */
export function hasCompareFields(r: Results | undefined): r is Results {
  return !!r && isNum(r.params?.workers) && isNum(r.params?.accounts) && isNum(r.params?.commands_per_day)
    && !!r.params?.shape && (r.ledger_rows_end === null || isNum(r.ledger_rows_end)) && typeof r.metrics?.on === "boolean"
    && !!r.headline && Array.isArray(r.published_per_s); // headline fields may be null (a short or stopped run)
}

/** A run's CPU probe more than this many times the fastest run's means a slower machine. */
export const SLOW_MACHINE_RATIO = 1.15;

/** The CPU probe while the load ran, µs, or null. */
export const probeUs = (r: Results | undefined): number | null => r?.machine?.during_p50_us ?? null;

/** The fastest probe among `results`, µs. */
export const fastestProbe = (results: Record<string, Results | undefined>): number | null => {
  const all = Object.values(results).map(probeUs).filter(isNum);
  return all.length ? Math.min(...all) : null;
};

/** The runs whose probe is more than SLOW_MACHINE_RATIO times the fastest one's: their machine
 *  was slower, so their figures are not comparable with the others'. */
export function slowMachines(results: Record<string, Results | undefined>): Set<string> {
  const fastest = fastestProbe(results);
  const slow = new Set<string>();
  if (fastest === null) return slow;
  for (const [id, r] of Object.entries(results)) {
    const us = probeUs(r);
    if (us !== null && us > fastest * SLOW_MACHINE_RATIO) slow.add(id);
  }
  return slow;
}

export interface MetricDef {
  key: string; label: string; format: (n: number) => string;
  /** "results": `Results.headline[key]`. "profile": `pick` reads it from the run's profile.json. */
  source?: "profile";
  pick?: (p: ProfileReport) => number | null;
}
const pct = (n: number) => `${(n * 100).toFixed(1)}%`;
const taken = <T,>(s: { taken: T } | { off: string } | undefined): T | null => (s && "taken" in s ? s.taken : null);
/** The mean of the workers' `read` shares of wall time (spec: the worker's `read` stage). */
const workerReadShare = (p: ProfileReport): number | null => {
  const shares = (taken(p.workers) ?? []).flatMap((c) => c.workers.flatMap((w) => w.stages.filter((s) => s.stage === "read" && s.share !== null).map((s) => s.share!)));
  return shares.length ? shares.reduce((a, b) => a + b, 0) / shares.length : null;
};
/** The api's `prepare` time over its `request` time, all replicas. */
const apiPrepareShare = (p: ProfileReport): number | null =>
  taken(p.api?.stages)?.all.find((s) => s.stage === "prepare")?.share ?? null;
export const METRICS: readonly MetricDef[] = [
  { key: "published_per_s_median", label: "median published/s", format: (n) => `${fmt(n)}/s` },
  { key: "published_per_s_p5", label: "p5 published/s", format: (n) => `${fmt(n)}/s` },
  { key: "accept_p99_ms", label: "p99 accept (ms)", format: fmtMs },
  { key: "publish_p99_ms", label: "p99 publish (ms)", format: fmtMs },
  { key: "worker_read_share", label: "workers' read share", format: pct, source: "profile", pick: workerReadShare },
  { key: "api_prepare_share", label: "api prepare share", format: pct, source: "profile", pick: apiPrepareShare },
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

/** Reader-facing name of a comparable group: the parts of comparableKey, in words. */
export function groupLabel(run: Comparable, axis: Axis): string {
  const p = run.params;
  const metrics = `metrics ${run.metrics.on ? "on" : "off"}`;
  const [replicas, connections, prepared] = switches(run);
  const experiment = [...(replicas !== 1 ? [`api×${replicas}`] : []), ...(connections !== 1 ? [`conn ${connections}`] : []), ...(prepared ? ["prepared"] : [])];
  const { containers } = workerShape(p);
  const ctr = containers === 1 ? [] : [`${containers} containers`]; // one container reads as before
  const img = image(run) ? [`img ${image(run).slice(0, 7)}`] : [];
  return (axis === "workers"
    ? [p.profile, `${fmt(p.accounts)} acc`, `k${p.commands_per_day}`, shapeText(p.shape), metrics, ...ctr, ...experiment, ...img]
    : [p.profile, `W${p.workers}`, shapeText(p.shape), metrics, ...ctr, ...experiment, ...img]).join(" · ");
}
/** Colour of a dot that is in no selection: its group's. */
export const GROUP_COLORS = ["#6f78c8", "#c88f6f", "#6fc8a2", "#c86fb0", "#a2c86f"] as const;

// ---- plan 13: staircase runs compared by capacity ----

/**
 * The key two staircase runs share when they may be joined by a line: comparableKey's rules with
 * the stair plan (start, step, step secs, warm-up, history concurrency) in place of the shape,
 * the accounts and commands per day (those are what the capacity charts plot against).
 */
export function stairKey(run: Comparable): string {
  const p = run.params;
  const st = stairOf(p.shape);
  const plan = st ? [st.start, st.step, st.step_secs, st.warmup_secs, st.history_c].join("/") : JSON.stringify(p.shape);
  return [p.profile, plan, p.workers, workerShape(p).containers, run.metrics.on, ...switches(run), image(run)].join("|");
}
/** A staircase run's plan in words, for a legend: "stair 500+500 · 30 s". */
export function stairLabel(run: Comparable): string {
  const st = stairOf(run.params.shape);
  return st ? `${run.params.profile} · stair ${fmt(st.start)}+${fmt(st.step)} · ${st.step_secs} s` : run.params.profile;
}

/** The data volume a run had: its accounts and the history commands per account before the stair. */
export const volumeGroup = (r: Comparable): string => `${r.params.accounts}|${r.params.history_commands_per_account ?? 0}`;
export const volumeLabel = (r: Comparable): string => `${fmt(r.params.accounts)} acc · history ${fmt(r.params.history_commands_per_account ?? 0)}/acc`;

export type CapacityKey = "max_sustained" | "p99_at_max" | "p50_first";
export const CAPACITY: ReadonlyArray<{ key: CapacityKey; label: string; format: (n: number) => string }> = [
  { key: "max_sustained", label: "max sustained decided/s", format: (n) => `${fmt(n)}/s` },
  { key: "p99_at_max", label: "p99 at max sustained (ms)", format: fmtMs },
  { key: "p50_first", label: "p50 at the first step (ms)", format: fmtMs },
];
/**
 * A staircase run's capacity figure, or null:
 * - max_sustained: the highest offered rate sustained;
 * - p99_at_max: the p99 of the step before the knee, the last step's when there is no knee and every step was
 *   assessed, null when the knee is the first step or max sustained is unknown;
 * - p50_first: the first step's p50.
 */
export function capacityMetric(r: Results | undefined, key: CapacityKey): number | null {
  const st = r?.staircase;
  if (!st || st.steps.length === 0) return null;
  const lat = (i: number, k: "p50" | "p99") => { const s = st.steps[i]; return s && s.latency_ms.count > 0 ? s.latency_ms[k] : null; };
  if (key === "max_sustained") return st.max_sustained_per_s;
  if (key === "p50_first") return lat(0, "p50");
  // no knee: the last step's p99 when every step was assessed; unknown when the search stopped early
  if (!st.knee) return st.max_sustained_per_s === null ? null : lat(st.steps.length - 1, "p99");
  return st.knee.step === 0 ? null : lat(st.knee.step - 1, "p99");
}

/** The CPU probe of a staircase run's first step, µs, or null. */
export const stepZeroProbe = (r: Results | undefined): number | null => r?.staircase?.steps[0]?.cpu_probe_p50_us ?? null;

/** The staircase runs whose first step's CPU probe is more than SLOW_MACHINE_RATIO times the
 *  fastest among the staircase runs with the same start rate (the same load on the probe). */
export function slowStair(results: Record<string, Results | undefined>): Set<string> {
  const byStart = new Map<number, Array<[string, number]>>();
  for (const [id, r] of Object.entries(results)) {
    const us = stepZeroProbe(r), start = r?.staircase?.plan.start;
    if (us === null || start === undefined) continue;
    byStart.set(start, [...(byStart.get(start) ?? []), [id, us]]);
  }
  const slow = new Set<string>();
  for (const runs of byStart.values()) {
    const min = Math.min(...runs.map(([, us]) => us));
    for (const [id, us] of runs) if (us > min * SLOW_MACHINE_RATIO) slow.add(id);
  }
  return slow;
}
