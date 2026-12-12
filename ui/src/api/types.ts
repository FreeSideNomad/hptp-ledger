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

/** A staircase of offered TPS (plan 13; harness stair.rs `StairPlan`). */
export interface StairPlan { start: number; step: number; steps: number; step_secs: number; warmup_secs: number; history_c: number }
/** The load shape: `closed`, `open`, `staircase`, or one the UI does not know (any single-key
 *  object: batch intake's, later), shown as its JSON. */
export type Shape = { closed: { c: number } } | { open: { rate: number } } | { staircase: StairPlan } | Record<string, unknown>;
/** The plan of a staircase shape, or null. */
export const stairOf = (shape: Shape | undefined | null): StairPlan | null => {
  const s = (shape as { staircase?: StairPlan } | undefined)?.staircase;
  return s && typeof s === "object" ? s : null;
};
/** A shape in words: `closed 256`, `open 500/s`, `stair 500→4,000 ×8`, or its JSON. */
export function shapeText(shape: Shape | undefined | null): string {
  const s = (shape ?? {}) as { closed?: { c: number }; open?: { rate: number } };
  const st = stairOf(shape);
  const n = (x: number) => Math.round(x).toLocaleString("en-US");
  if (s.closed) return `closed ${s.closed.c}`;
  if (s.open) return `open ${s.open.rate}/s`;
  if (st) return `stair ${n(st.start)}→${n(st.start + (st.steps - 1) * st.step)} ×${st.steps}`;
  return JSON.stringify(shape);
}

/** `{p50, p90, p99, max, count}` in ms (harness stair.rs `StepLatency`). */
export interface StepLatency { p50: number; p90: number; p99: number; max: number; count: number }
/** One step's figures (harness stair.rs `StepFigures`; spec plan 13 §1.5). */
export interface StairStep {
  index: number; offered_per_s: number; from_ms: number; to_ms: number;
  decided_per_s_median: number | null; published_per_s_median: number | null;
  latency_ms: StepLatency; rejected: number; errors: number;
  complete: boolean; order_late_share: number | null; driver_late_share: number | null;
  order_bound: boolean; driver_lag: boolean; cpu_probe_p50_us: number | null;
}
export type KneeReason = "throughput" | "latency" | "order";
/** A staircase run's steps (harness measure.rs `Staircase`): in the snapshot live, in results.json at the end. */
export interface Staircase {
  plan: StairPlan; start_ms: number; steps: StairStep[];
  tail: { count: number; latency_ms: StepLatency };
  assessed_steps: number;
  /** `host_cpu`: the knee step's driver lagged too; the system and the driver share the host's CPU (absent before it). */
  knee: { step: number; reason: KneeReason; host_cpu?: boolean } | null;
  /** The highest step that tracked cleanly: a lower bound on what the system sustains. */
  max_sustained_per_s: number | null;
  current_step: number | null;
}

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

/** Decided answers a second: `decided_per_s`, or its old name `accepted_per_s` before sync-posting. */
export const decidedSeries = (s: Snapshot): Series => s.throughput.decided_per_s ?? s.throughput.accepted_per_s;
/** Answer latency: `answered`, or its old name `accept` before sync-posting. */
export const answered = (s: Snapshot): Percentiles => s.latency_ms.answered ?? s.latency_ms.accept;

export interface Snapshot {
  at: string; // RFC 3339 (jiff Timestamp)
  day: string | null; // null until the run reaches its first day
  phase: string | null;
  throughput: {
    /** The old name of `decided_per_s` (sync-posting), still written for one release. */
    accepted_per_s: Series;
    /** Decided answers (200, 201, 422) a second; absent before sync-posting. */
    decided_per_s?: Series;
    published_per_s: Series;
    by_outcome: { deposited: number; withdrawn: number; rejected: number };
  };
  /** `accept` is the old name of `answered` (sync-posting), still written for one release. */
  latency_ms: { accept: Percentiles; answered?: Percentiles; publish: Percentiles };
  /** The batch queue's messages and the batch partitions still open; null until sampled.
   *  `partitions_open` is `parked` in an older answer (harness `Queue`'s serde alias): the guard reads it so. */
  queue: { depth: number | null; partitions_open: number | null };
  lag: { readstore: number | null; gl: number | null; archiver: number | null }; // null until sampled
  output_lag_s: { gl: number | null; recon_report: number | null; recon_checks: number | null };
  roll_s: Array<{ transit: number; day: string; seconds: number }>;
  findings: { expected: number; unexpected: number };
  /** The wait sampler's last 30 s (profiling spec); empty outside a profiled window. Absent in
   *  answers recorded before it existed. */
  db_waits?: DbWait[];
  /** A staircase run's steps so far (plan 13); absent or null otherwise. */
  staircase?: Staircase | null;
  /** How the run's postings go in (harness measure.rs `Snapshot.intake`); absent from older harnesses (online). */
  intake?: "online" | "batch" | "mixed" | null;
}

/** One key's share of its `name`'s samples (harness `profiling::sampler::DbWait`). */
export interface DbWait {
  name: string; // application_name: api-<host>-<i>, worker-<host>-<n>, sweep, ...
  state: string | null;
  wait_event_type: string | null;
  wait_event: string | null;
  share: number; // 0 to 1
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
  /** Plan 13: the profile's load, commands per day, faults ("none" or "some") and its history
   *  days under a staircase; absent from older harnesses. */
  load?: Shape;
  commands_per_day?: number;
  faults?: string;
  history_days?: number;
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
  /** Each batch worker's group, 1–50 (`BATCH_GROUP`; the deployed stack only). */
  batch_group?: number;
  accounts?: number;
  commands_per_day?: number;
  shape?: Shape;
  /** History commands per account before the stair (staircase only, 0–10,000). */
  history_per_account?: number;
}

export interface ResetState { state: "running" | "done" | "failed"; step: string; detail?: string }
export interface StackState {
  stack: StackKind;
  fresh: boolean;
  reasons: string[];
  reset: ResetState | null;
  current_run: string | null; // the run not ended, if any (3c7bfe5)
}

/** The most batch workers a run may have in all, `workers` × `worker_containers`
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
    /** Profiling spec experiment switches; absent in results written before they existed
     *  (read as 1, 1, false). */
    api_replicas?: number; api_db_connections?: number; prepared_statements?: boolean;
    /** Plan 13: history days, history commands driven per account, the stair's draws. */
    history_days?: number; history_commands_per_account?: number; stair_draws?: number;
  };
  /** Plan 13: the ledger's rows (≈, pg_stat) when the stair started; absent or null otherwise. */
  ledger_rows_start?: number | null;
  /** Plan 13: the staircase's steps, knee and max sustained; absent or null otherwise. */
  staircase?: Staircase | null;
  ledger_rows_end: number | null; // null when the ledger could not be read at the end
  metrics: { on: boolean; scrape_interval_s: number | null };
  headline: {
    published_per_s_median: number | null; published_per_s_p5: number | null;
    accept_p99_ms: number | null; publish_p99_ms: number | null; ordinary_roll_s: number | null;
    /** Sync-posting's headline (decided answers a second, the answer latency); absent before it.
     *  `accept_p99_ms` is the old name of `answered_p99_ms`, still written for one release. */
    decided_per_s_median?: number | null; decided_per_s_p5?: number | null; answered_p99_ms?: number | null;
  };
  published_per_s: Series;
  /** The commits behind the run (control.rs `commits`); `image` is the commit the stack's image was
   *  built from (`HPTP_IMAGE_COMMIT`), `null` where unknown. Only `image` is read here. */
  commits?: { image?: string | null; [key: string]: unknown };
  /** The CPU probe (harness cpu_probe.rs): a fixed piece of work timed before and during the
   *  load, in µs; absent in results written before it existed. */
  machine?: { idle_us: number | null; during_p50_us: number | null; during_p90_us: number | null; samples: number };
  /** The error that ended a run (a string, e.g. an opening that failed); `null` when it ended
   *  without one (a run can fail its checks with `null`). Seen in the recording of plan 10 ce57557. */
  error?: string | null;
  // also written (control.rs `finish`), not read by the UI: see RESULTS_IGNORED_KEYS
  [key: string]: unknown;
}

/** The keys of results.json beyond the ones `Results` types, as the harness writes them
 *  (control.rs `finish`; checked against a recording of ce57557 in test/recording.test.tsx).
 *  Sync-posting adds `decided` (commands decided; `accepted` is its old name, kept for one
 *  release), `unresolved` (V3's `unresolved` findings) and `wal` (`bytes_per_decided`,
 *  `syncs_per_decided`, `records_per_decided` over the full-volume day's intake; `null` when
 *  `pg_stat_wal` was not read).
 *  `stack` is `{kind, limits}` with `limits` a string ("none") when no limits are set;
 *  `commits` fields are `null` when unknown; `figures` has `judged`, `notes`,
 *  `negative_publish_latencies`, `published_by_type`, `rejection_share`. */
export const RESULTS_IGNORED_KEYS: readonly string[] = ["accepted", "commits", "criteria", "decided", "error",
  "faults", "figures", "findings", "notes", "performance", "profile", "run_id", "sent", "snapshot", "stack", "status",
  "unresolved", "wal"];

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
// any single-key object: a shape the UI does not know (batch intake's, later) is shown as JSON
const isShape = (v: unknown): v is Shape =>
  isRec(v) && Object.keys(v).length === 1 && isRec(Object.values(v)[0]);
const isStepLatency = shapeOf({ p50: num, p90: num, p99: num, max: num, count: num });
const isStairPlan = shapeOf({ start: num, step: num, steps: num, step_secs: num, warmup_secs: num, history_c: num });
export const isStaircase = (v: unknown): v is Staircase => shapeOf({
  plan: isStairPlan, start_ms: num,
  steps: arrOf(shapeOf({
    index: num, offered_per_s: num, from_ms: num, to_ms: num,
    decided_per_s_median: nullable(num), published_per_s_median: nullable(num),
    latency_ms: isStepLatency, rejected: num, errors: num,
    complete: bool, order_late_share: nullable(num), driver_late_share: nullable(num),
    order_bound: bool, driver_lag: bool, cpu_probe_p50_us: nullable(num),
  })),
  tail: shapeOf({ count: num, latency_ms: isStepLatency }),
  assessed_steps: num,
  knee: nullable(shapeOf({ step: num, reason: oneOf(["throughput", "latency", "order"] as const), host_cpu: opt(bool) })),
  max_sustained_per_s: nullable(num), current_step: nullable(num),
})(v);
const isStateName = oneOf(RUN_STATES);
const isCriteria = shapeOf({
  correctness: oneOf(CRITERIA), liveness: oneOf(CRITERIA), performance: oneOf(CRITERIA),
});

export const isStatus = (v: unknown): v is Status => shapeOf({
  run_id: str, profile: str, seed: num, stack: oneOf(["local", "deployed"] as const),
  state: isStateName, day: opt(str), phase: opt(str),
  started_at: str, ended_at: opt(str), criteria: isCriteria,
})(v);

/** A snapshot's queue: `{depth, partitions_open}`, or `{depth, parked}` as written before batch
 *  intake. The old name is copied to the new one in place, so a guarded snapshot always has it. */
const isQueue = (v: unknown): boolean => {
  if (!isRec(v) || !nullable(num)(v.depth)) return false;
  if ("partitions_open" in v) return nullable(num)(v.partitions_open);
  if (!("parked" in v) || !nullable(num)(v.parked)) return false;
  v.partitions_open = v.parked;
  return true;
};

export const isSnapshot = (v: unknown): v is Snapshot => shapeOf({
  at: str, day: nullable(str), phase: nullable(str),
  throughput: shapeOf({
    accepted_per_s: isSeries, published_per_s: isSeries,
    by_outcome: shapeOf({ deposited: num, withdrawn: num, rejected: num }),
  }),
  latency_ms: shapeOf({ accept: isP, publish: isP }),
  queue: isQueue,
  lag: shapeOf({ readstore: nullable(num), gl: nullable(num), archiver: nullable(num) }),
  output_lag_s: shapeOf({ gl: nullable(num), recon_report: nullable(num), recon_checks: nullable(num) }),
  roll_s: arrOf(shapeOf({ transit: num, day: str, seconds: num })),
  findings: shapeOf({ expected: num, unexpected: num }),
  db_waits: opt(arrOf(shapeOf({
    name: str, state: nullable(str), wait_event_type: nullable(str), wait_event: nullable(str), share: num,
  }))),
  staircase: opt(nullable(isStaircase)),
  intake: opt(nullable(oneOf(["online", "batch", "mixed"] as const))),
})(v);

export const isFinding = (v: unknown): v is Finding => shapeOf({
  check: oneOf(FINDING_CHECKS), transit: opt(num), day: opt(str), account: opt(num),
  detail: str, expected: bool,
})(v);
export const isFindings = (v: unknown): v is Finding[] => arrOf(isFinding)(v);

export const isProfile = (v: unknown): v is Profile => shapeOf({
  name: str, path: str, stack: oneOf(["local", "deployed"] as const),
  accounts: num, first_day: str, last_day: str,
  load: opt(isShape), commands_per_day: opt(num), faults: opt(str), history_days: opt(num),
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
    api_replicas: opt(num), api_db_connections: opt(num), prepared_statements: opt(bool),
    history_days: opt(num), history_commands_per_account: opt(num), stair_draws: opt(num),
  }),
  ledger_rows_end: nullable(num),
  metrics: shapeOf({ on: bool, scrape_interval_s: nullable(num) }),
  headline: shapeOf({
    published_per_s_median: nullable(num), published_per_s_p5: nullable(num), accept_p99_ms: nullable(num),
    publish_p99_ms: nullable(num), ordinary_roll_s: nullable(num),
  }),
  published_per_s: isSeries,
  machine: opt(shapeOf({ idle_us: nullable(num), during_p50_us: nullable(num), during_p90_us: nullable(num), samples: num })),
  ledger_rows_start: opt(nullable(num)),
  staircase: opt(nullable(isStaircase)),
})(v);

export const isApiError = (v: unknown): v is ApiError => shapeOf({ error: str, message: str, run_id: opt(str) })(v);

// ---- the profile report (GET /runs/{id}/profile) ---------------------------
// Written by hand from harness/src/profiling/report/{mod,sections}.rs at 3169416 and checked
// against test/fixtures/profile.json, which the harness's own test serialises
// (`WRITE_UI_FIXTURE=1 cargo test ui_fixture`). Only the parts the Profile view reads are typed.

/** A part of the report: its data, or off and why. */
export type Section<T> = { taken: T } | { off: string };

/** A quantile, or `{above}` when it fell in the +Inf bucket (harness `Quantile`, untagged). */
export type Quantile = number | { above: number };
export interface StageRow {
  stage: string; count: number; sum_s: number; mean_s: number | null;
  p50_s: Quantile | null; p99_s: Quantile | null; share: number | null;
}
/** A step's mean over one queue-depth window; `share` only in reports written before batch intake. */
export interface StepStage { stage: string; share?: number | null; mean_s: number | null }
/** `outer` (the old worker's outer stages) only in reports written before batch intake. */
export interface DepthStep { t: number; depth: number | null; outer?: StepStage[]; inner: StepStage[] }
/** One per-command worker's outer stages: reports written before batch intake only. */
export interface WorkerSplit {
  worker: string; wall_s: number; stages: StageRow[]; queue_wait: StageRow | null; unaccounted: number;
}
/**
 * One process's posting steps (harness sections.rs `WorkerContainer`): `inner` (shares of their
 * sum), `inner_s` and `postings` (lock_command's count). A report written before batch intake has
 * no `inner_s` or `postings` and has the per-command workers' `workers`, `handle_*`,
 * `inner_coverage` and `decode_remainder` instead: the view shows whichever it finds.
 */
export interface WorkerContainer {
  instance: string; host: string | null; inner: StageRow[]; over_depth: DepthStep[];
  inner_s?: number; postings?: number;
  workers?: WorkerSplit[]; handle_s?: number; handle_count?: number; inner_coverage?: number | null; decode_remainder?: number | null;
}
export interface Calls { per_command: number | null; calls: number; found: Record<string, number>; missing: string[] }
export interface WorkerRoundTrips {
  commands: number; total_per_command: number; workers: Calls; with_sweep: Calls;
  sweep_rolls: number | null; sweep_catch_ups: number | null;
}
export interface ApiReplica { instance: string; host: string | null; stages: StageRow[]; requests: number }
export interface ApiStages { replicas: ApiReplica[]; all: StageRow[]; round_trips_per_command: number | null }
export interface ApiStatement {
  name: string; query: string; calls: number; server_plan_ms_mean: number; server_exec_ms_mean: number;
}
export interface Spread {
  replicas: number; shares: Record<string, number>; least: number | null; valid_for_q2: boolean; why_invalid: string | null;
}
export interface ConsumerLegs {
  consumer: string; legs: StageRow[]; sum_of_means_s: number | null; accept_to_applied_mean_s: number | null; gap: number | null;
}
export interface ObserverLeg { stage: string; count: number; mean_ms: number; p50_ms: number; p99_ms: number }
export interface Split {
  ledger_to_kafka_mean_s: number; ledger_part_s: number; debezium_and_produce_s: number;
  debezium_behind_ms_mean: number | null; debezium_behind_ms_max: number | null; estimate: boolean;
}
export interface ConsumerStages {
  consumer: string; stages: StageRow[]; gauges: Record<string, number>;
  mongo_calls_per_event: number | null; document_bytes_mean: number | null;
}
export interface ConsumeRate { consumer: string; events: number; seconds: number; per_s: number }
export interface ReadstoreStep {
  t: number; events: number; cost_per_event_s: number | null; mongo_calls_per_event: number | null; document_bytes_mean: number | null;
}
export interface WaitGroup {
  name: string; instances: string[]; samples: number;
  rows: Array<{ state: string | null; wait_event_type: string | null; wait_event: string | null; share: number }>;
}
export interface TopStatement {
  database: string | null; queryid: number | null; query: string; calls: number;
  total_exec_ms: number; mean_exec_ms: number; total_plan_ms: number; rows: number; share: number;
}
export interface SlowPlan {
  query: string; plan: string; samples: number; duration_ms_mean: number; duration_ms_max: number;
  first_at_ms: number; last_at_ms: number; depth_min: number | null; depth_max: number | null;
}
export interface ContainerSummary {
  name: string; samples: number; cpu_mean_percent: number; cpu_peak_percent: number; mem_mean_bytes: number; mem_peak_bytes: number;
}
export interface FlameEntry { role: string; host: string | null; status: "taken" | "off" | "failed"; why?: string; file: string | null }

export interface ProfileReport {
  run_id: string;
  build_failed: string | null;
  state: unknown;
  error: unknown;
  window: { kind: string; from_ms: number; to_ms: number; seconds: number; note: string | null };
  prometheus: { on: boolean; why_off: string | null; series: { hptp: number | null; all: number | null } | null };
  settings: {
    api_replicas: number; api_db_connections: number; prepared_statements: boolean; track_planning: boolean;
    sampler: { on: boolean; hz: number; samples: number };
    auto_explain: { on: boolean; log_min_duration_ms: number; sample_rate: number };
  };
  stage_names: string[];
  summary: string[];
  checks: Array<{ name: string; ok: boolean | null; detail: string }>;
  workers: Section<WorkerContainer[]>;
  worker_round_trips: Section<WorkerRoundTrips>;
  api: {
    stages: Section<ApiStages>;
    statements: Section<ApiStatement[]>;
    residual: { label: string; client_ms_per_statement: number | null; server_ms_per_statement: number | null; residual_ms: number | null; why_not: string | null };
    accept: { harness_mean_ms: number | null; harness_run_mean_ms: number | null; request_mean_ms: number | null; minus_request_ms: number | null };
    spread: Section<Spread>;
    backend_active_share: Section<Record<string, number>>;
    notes: string[];
  };
  legs: {
    consumers: Section<ConsumerLegs[]>;
    observer: Section<{ legs: ObserverLeg[]; sum_of_means_ms: number | null; accept_to_applied_mean_ms: number | null; gap: number | null }>;
    split: Section<Split>;
  };
  drain: {
    timeline: unknown; per_consumer: unknown; from_ms: number | null; to_ms: number | null;
    rates: Section<ConsumeRate[]>; stages: Section<ConsumerStages[]>;
  };
  consumers: Section<ConsumerStages[]>;
  readstore_over_run: Section<ReadstoreStep[]>;
  db_waits: Section<WaitGroup[]>;
  statements: Section<TopStatement[]>;
  slow_plans: Section<SlowPlan[]>;
  containers: Section<ContainerSummary[]>;
  flames: Section<FlameEntry[]>;
  harness: { accept: unknown; accept_mean_ms: number | null; max_queue_depth: number | null };
  notes: string[];
}

/** A report has its run id, a window, settings and a list of notes; its parts are read defensively. */
export const isProfileReport = (v: unknown): v is ProfileReport => shapeOf({
  run_id: str, window: isRec, prometheus: isRec, settings: isRec, summary: arrOf(str), notes: arrOf(str),
  api: isRec, legs: isRec, drain: isRec, harness: isRec,
})(v);
