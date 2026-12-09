// Types of the harness's control API, written by hand from plan 10's section
// "The control API" at research commit 94a4845 (hptp-load, `serve`), with the
// fields of plan 10b's asks 1-4. When plan 10 changes the API, change this file,
// test/fixtures/ and the plan-10b task that is affected, together.

export type RunState =
  | "preparing" | "running" | "draining" | "verifying" | "passed" | "failed" | "stopped";
export const RUN_STATES: readonly RunState[] =
  ["preparing", "running", "draining", "verifying", "passed", "failed", "stopped"];
export const ENDED_STATES: readonly RunState[] = ["passed", "failed", "stopped"];
export const isEnded = (s: RunState): boolean => ENDED_STATES.includes(s);

export type Phase = "setup" | "opening" | "intake" | "barrier" | "fault" | "last_day" | "drain" | "verify";
export const PHASES: readonly Phase[] =
  ["setup", "opening", "intake", "barrier", "fault", "last_day", "drain", "verify"];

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
  phase?: Phase;
  started_at: string;
  ended_at?: string;
  criteria: Criteria;
}

export interface Percentiles { p50: number; p95: number; p99: number; max: number; count: number }
export type Series = Array<[number, number]>; // [unix second, value]

export interface Snapshot {
  at: number | string; // the contract does not give its type; both are accepted
  day: string;
  phase: string;
  throughput: {
    accepted_per_s: Series;
    published_per_s: Series;
    by_outcome: { deposited: number; withdrawn: number; rejected: number };
  };
  latency_ms: { accept: Percentiles; publish: Percentiles };
  queue: { depth: number; parked: number };
  lag: { readstore: number; gl: number; archiver: number };
  output_lag_s: { gl: number | null; recon_report: number | null; recon_checks: number | null };
  roll_s: Array<{ transit: string; day: string; seconds: number }>;
  findings: { expected: number; unexpected: number };
}

export type FindingCheck = "V1" | "V2" | "V3" | "V4" | "V5" | "V6" | "V7" | "V8" | "V9" | "preflight" | "liveness";
export const FINDING_CHECKS: readonly string[] =
  ["V1", "V2", "V3", "V4", "V5", "V6", "V7", "V8", "V9", "preflight", "liveness"];

export interface Finding {
  check: FindingCheck;
  transit?: string;
  day?: string;
  account?: string;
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
  workers?: number;
  accounts?: number;
  commands_per_day?: number;
  shape?: Shape;
}

export interface StartRequest { profile: string; seed?: number; overrides?: Overrides }

export interface ResetState { state: "running" | "done" | "failed"; step: string; detail?: string }
export interface StackState {
  stack: StackKind;
  fresh: boolean;
  reasons: string[];
  reset: ResetState | null;
}

export interface Results {
  params: {
    profile: string; seed: number; workers: number; accounts: number;
    commands_per_day: number; shape: Shape;
  };
  ledger_rows_end: number;
  metrics: { on: boolean; scrape_interval_s: number | null };
  headline: {
    published_per_s_median: number; published_per_s_p5: number;
    accept_p99_ms: number; publish_p99_ms: number; ordinary_roll_s: number;
  };
  published_per_s: Series;
  // plan 10 adds its own figures and criteria; they pass through untyped
  [key: string]: unknown;
}

export type ErrorCode =
  | "bad_host" | "bad_origin" | "bad_content_type" | "run_active" | "stack_not_fresh"
  | "no_profile" | "bad_override" | "reset_active" | "not_deployed" | "no_run"
  | "ended" | "not_ended";
export interface ApiError { error: string; message: string }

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
  state: isStateName, day: opt(str), phase: opt(oneOf(PHASES)),
  started_at: str, ended_at: opt(str), criteria: isCriteria,
})(v);

export const isSnapshot = (v: unknown): v is Snapshot => shapeOf({
  at: (x) => num(x) || str(x), day: str, phase: str,
  throughput: shapeOf({
    accepted_per_s: isSeries, published_per_s: isSeries,
    by_outcome: shapeOf({ deposited: num, withdrawn: num, rejected: num }),
  }),
  latency_ms: shapeOf({ accept: isP, publish: isP }),
  queue: shapeOf({ depth: num, parked: num }),
  lag: shapeOf({ readstore: num, gl: num, archiver: num }),
  output_lag_s: shapeOf({ gl: nullable(num), recon_report: nullable(num), recon_checks: nullable(num) }),
  roll_s: arrOf(shapeOf({ transit: str, day: str, seconds: num })),
  findings: shapeOf({ expected: num, unexpected: num }),
})(v);

export const isFinding = (v: unknown): v is Finding => shapeOf({
  check: oneOf(FINDING_CHECKS), transit: opt(str), day: opt(str), account: opt(str),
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
})(v);

export const isResults = (v: unknown): v is Results => shapeOf({
  params: shapeOf({
    profile: str, seed: num, workers: num, accounts: num, commands_per_day: num, shape: isShape,
  }),
  ledger_rows_end: num,
  metrics: shapeOf({ on: bool, scrape_interval_s: nullable(num) }),
  headline: shapeOf({
    published_per_s_median: num, published_per_s_p5: num, accept_p99_ms: num,
    publish_p99_ms: num, ordinary_roll_s: num,
  }),
  published_per_s: isSeries,
})(v);

export const isApiError = (v: unknown): v is ApiError => shapeOf({ error: str, message: str })(v);
