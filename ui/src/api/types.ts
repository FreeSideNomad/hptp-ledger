// Types of the harness's control API, written by hand from what plan 10 serializes at
// hptp-ledger commit 3c7bfe5 (harness/src/api.rs, control.rs, measure.rs, verify.rs), and the
// worker containers of plan 11 as 1a25318 serializes them (control.rs `Overrides`, `Params`).
// serde's rules as the Rust code uses them: an Option with skip_serializing_if is absent when
// None (optional here); an Option without it is null (`| null` here); jiff Timestamp is an
// RFC 3339 string with up to nine fractional digits; jiff Date is "YYYY-MM-DD"; a tuple is an
// array. When plan 10 changes the API, change this file and test/fixtures/ together.

export type RunState =
  | "preparing" | "running" | "draining" | "verifying" | "passed" | "failed" | "stopped";
export const RUN_STATES: readonly RunState[] =
  ["preparing", "running", "draining", "verifying", "passed", "failed", "stopped"];
export const ENDED_STATES: readonly RunState[] = ["passed", "failed", "stopped"];
export const isEnded = (s: RunState): boolean => ENDED_STATES.includes(s);

/** The phases the harness is known to report; the wire value is any string. */
export type Phase = "setup" | "opening" | "intake" | "barrier" | "fault" | "last_day" | "drain" | "verify";

export type Criterion = "pending" | "passed" | "failed" | "not_set";
export const CRITERIA: readonly Criterion[] = ["pending", "passed", "failed", "not_set"];

export type StackKind = "local" | "deployed";

export type Shape = { closed: { c: number } } | { open: { rate: number } };

export interface Criteria { correctness: Criterion; liveness: Criterion; performance: Criterion }

export interface Status {
  run_id: string;
  profile: string;
  seed: number;
  stack: StackKind;
  state: RunState;
  day?: string; // YYYY-MM-DD
  phase?: string;
  started_at: string;
  ended_at?: string;
  criteria: Criteria;
}

export interface Percentiles { p50: number; p95: number; p99: number; max: number; count: number }
export type Series = Array<[number, number]>; // [unix second, value]

/** The whole Unix second of a jiff RFC 3339 timestamp (`Snapshot.at`, `started_at`); NaN if unparsable. */
export const epochSeconds = (ts: string): number => Math.floor(Date.parse(ts) / 1000);

export interface Snapshot {
  at: string; // RFC 3339 (jiff Timestamp)
  day: string | null; // null until the run reaches its first day
  phase: string | null;
  throughput: {
    accepted_per_s: Series;
    published_per_s: Series;
    by_outcome: { deposited: number; withdrawn: number; rejected: number };
  };
  latency_ms: { accept: Percentiles; publish: Percentiles };
  queue: { depth: number | null; parked: number | null }; // null until sampled
  lag: { readstore: number | null; gl: number | null; archiver: number | null }; // null until sampled
  output_lag_s: { gl: number | null; recon_report: number | null; recon_checks: number | null };
  roll_s: Array<{ transit: number; day: string; seconds: number }>;
  findings: { expected: number; unexpected: number };
}

export type FindingCheck = "V1" | "V2" | "V3" | "V4" | "V5" | "V6" | "V7" | "V8" | "V9" | "preflight" | "liveness";
export const FINDING_CHECKS: readonly string[] =
  ["V1", "V2", "V3", "V4", "V5", "V6", "V7", "V8", "V9", "preflight", "liveness"];

export interface Finding {
  check: FindingCheck;
  transit?: number;
  day?: string;
  account?: number;
  detail: string;
  expected: boolean;
}

export interface Profile {
  name: string;
  path: string;
  stack: StackKind;
  accounts: number;
  first_day: string;
  last_day: string;
}

export interface RunListItem {
  run_id: string;
  profile: string;
  state: RunState;
  started_at: string;
  ended_at?: string;
}

export interface Overrides {
  /** Workers per worker container. */
  workers?: number;
  /** Worker containers, 1–8 (plan 11; the deployed stack only). */
  worker_containers?: number;
  accounts?: number;
  commands_per_day?: number;
  shape?: Shape;
}

export interface ResetState { state: "running" | "done" | "failed"; step: string; detail?: string }
export interface StackState {
  stack: StackKind;
  fresh: boolean;
  reasons: string[];
  reset: ResetState | null;
  current_run: string | null; // the run not ended, if any (3c7bfe5)
}

/** The most intake workers a run may have in all, `workers` × `worker_containers`
 *  (control.rs `MAX_WORKERS_TOTAL`); the harness's `bad_override` is the authority. */
export const MAX_WORKERS_TOTAL = 128;

export interface Results {
  params: {
    profile: string; seed: number;
    /** Workers per worker container. */
    workers: number;
    /** Absent in runs before plan 11 (read as 1): use `workerShape`. */
    worker_containers?: number;
    /** `workers` × `worker_containers`; absent before plan 11 (read as `workers`): use `workerShape`. */
    workers_total?: number;
    accounts: number;
    commands_per_day: number; shape: Shape;
  };
  ledger_rows_end: number | null; // null when the ledger could not be read at the end
  metrics: { on: boolean; scrape_interval_s: number | null };
  headline: {
    published_per_s_median: number | null; published_per_s_p5: number | null;
    accept_p99_ms: number | null; publish_p99_ms: number | null; ordinary_roll_s: number | null;
  };
  published_per_s: Series;
  /** The error that ended a run (a string, e.g. an opening that failed); `null` when it ended
   *  without one (a run can fail its checks with `null`). Seen in the recording of plan 10 ce57557. */
  error?: string | null;
  // also written (control.rs `finish`), not read by the UI: see RESULTS_IGNORED_KEYS
  [key: string]: unknown;
}

/** The keys of results.json beyond the ones `Results` types, as the harness writes them
 *  (control.rs `finish`; checked against a recording of ce57557 in test/recording.test.tsx).
 *  `stack` is `{kind, limits}` with `limits` a string ("none") when no limits are set;
 *  `commits` fields are `null` when unknown; `figures` has `judged`, `notes`,
 *  `negative_publish_latencies`, `published_by_type`, `rejection_share`. */
export const RESULTS_IGNORED_KEYS: readonly string[] = ["accepted", "commits", "criteria", "error", "faults",
  "figures", "findings", "notes", "performance", "profile", "run_id", "sent", "snapshot", "stack", "status"];

/** A run's worker containers and its workers in all; results without the plan 11 fields
 *  (older runs) are one container, `workers` in all. */
export function workerShape(p: Results["params"]): { containers: number; total: number } {
  const containers = p.worker_containers ?? 1;
  return { containers, total: p.workers_total ?? p.workers * containers };
}

/** `run_id` comes with `run_active` only (3c7bfe5): the run not ended. */
export interface ApiError { error: string; message: string; run_id?: string }

// ---- runtime guards -------------------------------------------------------

type Rec = Record<string, unknown>;
const isRec = (v: unknown): v is Rec => typeof v === "object" && v !== null && !Array.isArray(v);
const num = (v: unknown): v is number => typeof v === "number" && Number.isFinite(v);
const str = (v: unknown): v is string => typeof v === "string";
const bool = (v: unknown): v is boolean => typeof v === "boolean";
const oneOf = <T extends string>(list: readonly T[]) => (v: unknown): v is T => str(v) && (list as readonly string[]).includes(v);
const opt = (f: (v: unknown) => boolean) => (v: unknown) => v === undefined || f(v);
const nullable = (f: (v: unknown) => boolean) => (v: unknown) => v === null || f(v);
const arrOf = (f: (v: unknown) => boolean) => (v: unknown) => Array.isArray(v) && v.every(f);
const shapeOf = (spec: Record<string, (v: unknown) => boolean>) => (v: unknown): boolean =>
  isRec(v) && Object.entries(spec).every(([k, f]) => f(v[k]));

const isPair = (v: unknown) => Array.isArray(v) && v.length === 2 && num(v[0]) && num(v[1]);
const isSeries = arrOf(isPair);
const isP = shapeOf({ p50: num, p95: num, p99: num, max: num, count: num });
const isShape = (v: unknown): v is Shape =>
  isRec(v) && Object.keys(v).length === 1 &&
  (shapeOf({ closed: shapeOf({ c: num }) })(v) || shapeOf({ open: shapeOf({ rate: num }) })(v));
const isStateName = oneOf(RUN_STATES);
const isCriteria = shapeOf({
  correctness: oneOf(CRITERIA), liveness: oneOf(CRITERIA), performance: oneOf(CRITERIA),
});

export const isStatus = (v: unknown): v is Status => shapeOf({
  run_id: str, profile: str, seed: num, stack: oneOf(["local", "deployed"] as const),
  state: isStateName, day: opt(str), phase: opt(str),
  started_at: str, ended_at: opt(str), criteria: isCriteria,
})(v);

export const isSnapshot = (v: unknown): v is Snapshot => shapeOf({
  at: str, day: nullable(str), phase: nullable(str),
  throughput: shapeOf({
    accepted_per_s: isSeries, published_per_s: isSeries,
    by_outcome: shapeOf({ deposited: num, withdrawn: num, rejected: num }),
  }),
  latency_ms: shapeOf({ accept: isP, publish: isP }),
  queue: shapeOf({ depth: nullable(num), parked: nullable(num) }),
  lag: shapeOf({ readstore: nullable(num), gl: nullable(num), archiver: nullable(num) }),
  output_lag_s: shapeOf({ gl: nullable(num), recon_report: nullable(num), recon_checks: nullable(num) }),
  roll_s: arrOf(shapeOf({ transit: num, day: str, seconds: num })),
  findings: shapeOf({ expected: num, unexpected: num }),
})(v);

export const isFinding = (v: unknown): v is Finding => shapeOf({
  check: oneOf(FINDING_CHECKS), transit: opt(num), day: opt(str), account: opt(num),
  detail: str, expected: bool,
})(v);
export const isFindings = (v: unknown): v is Finding[] => arrOf(isFinding)(v);

export const isProfile = (v: unknown): v is Profile => shapeOf({
  name: str, path: str, stack: oneOf(["local", "deployed"] as const),
  accounts: num, first_day: str, last_day: str,
})(v);
export const isProfiles = (v: unknown): v is Profile[] => arrOf(isProfile)(v);

export const isRunListItem = (v: unknown): v is RunListItem => shapeOf({
  run_id: str, profile: str, state: isStateName, started_at: str, ended_at: opt(str),
})(v);
export const isRunList = (v: unknown): v is RunListItem[] => arrOf(isRunListItem)(v);

export const isStartResponse = (v: unknown): v is { run_id: string } => shapeOf({ run_id: str })(v);

export const isStackState = (v: unknown): v is StackState => shapeOf({
  stack: oneOf(["local", "deployed"] as const), fresh: bool, reasons: arrOf(str),
  reset: nullable(shapeOf({
    state: oneOf(["running", "done", "failed"] as const), step: str, detail: opt(str),
  })),
  current_run: nullable(str),
})(v);

export const isResults = (v: unknown): v is Results => shapeOf({
  params: shapeOf({
    profile: str, seed: num, workers: num, worker_containers: opt(num), workers_total: opt(num),
    accounts: num, commands_per_day: num, shape: isShape,
  }),
  ledger_rows_end: nullable(num),
  metrics: shapeOf({ on: bool, scrape_interval_s: nullable(num) }),
  headline: shapeOf({
    published_per_s_median: nullable(num), published_per_s_p5: nullable(num), accept_p99_ms: nullable(num),
    publish_p99_ms: nullable(num), ordinary_roll_s: nullable(num),
  }),
  published_per_s: isSeries,
})(v);

export const isApiError = (v: unknown): v is ApiError => shapeOf({ error: str, message: str, run_id: opt(str) })(v);
