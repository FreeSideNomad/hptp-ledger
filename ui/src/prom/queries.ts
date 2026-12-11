// Every PromQL query the UI sends, keyed by node and field (plan 10b spec, "The component
// diagram", node table). `poll()` sends them in parallel to `<base>/api/v1/query`.

import type { FetchFn } from "../api/harness";

export interface QueryContext {
  /** Start of the run, ms since the epoch; undefined when no run is going. */
  runStartedAtMs: number | undefined;
  nowMs: number;
}
export interface Query {
  node: string;
  field: string;
  /** PromQL, given the run's duration in whole seconds (at least 1). */
  promql: (runSeconds: number) => string;
}
export interface Sample { labels: Record<string, string>; value: number }
export type PollResult = Record<string, Sample[] | null>;

const q = (node: string, field: string, promql: string | ((d: number) => string)): Query =>
  ({ node, field, promql: typeof promql === "string" ? () => promql : promql });

const run = (metric: string) => (d: number) => `sum(increase(${metric}[${d}s]))`;

// The batch metrics carry `instance` only (no `worker` label): one series per batch-worker
// container, so `batch.busy` is summed by instance and the rest over all containers.
/** The stream consumers, which export `hptp_<consumer>_events_total` and `hptp_<consumer>_stage_seconds`.
 *  Reconciliation reads no stream: it queries the stores, and shows its days pending. */
export const CONSUMERS = ["gl", "readstore", "archiver"] as const;

/** Stage seconds per second over 30 s (a stage's share of time) and its p99, for each role (profiling spec, "The UI").
 *  `worker_inner` is the posting steps (`hptp_worker_stage_seconds`, no `worker` label: per process), recorded by
 *  every process that posts: the batch workers, and the api replicas on the direct path. */
function stageQueries(): Query[] {
  const sum = (role: string, by: string, sel = "") => `sum by (${by}) (rate(hptp_${role}_stage_seconds_sum${sel}[30s]))`;
  const p99 = (role: string, by: string, sel = "") =>
    `histogram_quantile(0.99, sum by (${by}, le) (rate(hptp_${role}_stage_seconds_bucket${sel}[30s])))`;
  const out: Query[] = [
    q("stages", "api", sum("api", "stage")), q("stages", "api_p99", p99("api", "stage")),
    q("stages", "worker_inner", sum("worker", "instance, stage", '{worker=""}')),
    q("stages", "worker_inner_p99", p99("worker", "instance, stage", '{worker=""}')),
  ];
  for (const c of CONSUMERS) out.push(q("stages", c, sum(c, "stage")), q("stages", `${c}_p99`, p99(c, "stage")));
  return out;
}

export const QUERIES: readonly Query[] = [
  q("intake", "by_status", "sum by (status) (rate(hptp_intake_requests_total[10s]))"),
  // batch intake (the batch queue and the batch-worker containers)
  q("batch", "lines_per_s", "sum by (status) (rate(hptp_batch_lines_total[10s]))"),
  q("batch", "failed_per_s", "sum by (reason) (rate(hptp_batch_failed_lines_total[10s]))"),
  q("batch", "lock_retries_per_s", "sum(rate(hptp_batch_lock_retries_total[10s]))"),
  q("batch", "pass_restarts", (d) => `sum by (cause) (increase(hptp_batch_pass_restarts_total[${d}s]))`),
  // lines loaded by new uploads (each counted once its load commits): the API to batch queue edge
  q("batch", "uploaded_per_s", "sum(rate(hptp_batch_lines_uploaded_total[10s]))"),
  // each batch-worker container's own p99 group time, on its tile
  q("batch", "group_p99_s", "histogram_quantile(0.99, sum by (instance, le) (rate(hptp_batch_group_seconds_bucket[30s])))"),
  // each container's batch workers (BATCH_WORKERS), which its busy share divides by
  q("batch", "workers", "max by (instance) (hptp_batch_workers)"),
  // gauges every batch-worker container's monitor sets alike (from the database): max, not sum
  q("batch", "batches", "max by (state) (hptp_batches)"),
  q("batch", "partitions_open", "max(hptp_batch_partitions_open)"),
  q("batch", "partitions_parked", "max(hptp_batch_partitions_parked)"),
  q("batch", "stalled_s", "max(hptp_batch_partition_stalled_seconds)"),
  // group seconds per second: the container's workers busy in groups (1 = one worker all the time)
  q("batch", "busy", "sum by (instance) (rate(hptp_batch_group_seconds_sum[10s]))"),
  q("rolls", "by", "sum by (by) (rate(hptp_rolls_total[10s]))"),
  q("postgres", "commits_per_s", 'rate(pg_stat_database_xact_commit{datname="ledger"}[10s])'),
  q("postgres", "live_rows", 'pg_stat_user_tables_n_live_tup{schemaname="public",relname=~"account|ledger_entry|command_outcome"}'),
  q("postgres", "slot_lag_bytes",
    'pg_replication_slots_slot_current_wal_lsn{slot_name="ledger_outbox"} - pg_replication_slots_slot_confirmed_flush_lsn{slot_name="ledger_outbox"}'),
  q("debezium", "events_seen", "debezium_metrics_TotalNumberOfEventsSeen"),
  q("debezium", "events_per_s", "rate(debezium_metrics_TotalNumberOfEventsSeen[10s])"),
  q("debezium", "behind_ms", "debezium_metrics_MilliSecondsBehindSource"),
  q("kafka", "records", 'sum(kafka_topic_partition_current_offset{topic="events"})'),
  q("kafka", "in_per_s", 'sum(rate(kafka_topic_partition_current_offset{topic="events"}[10s]))'),
  q("archiver", "objects", run("hptp_archiver_objects_total")),
  q("archiver", "bytes", run("hptp_archiver_bytes_total")),
  q("gl", "lines", run("hptp_gl_lines_total")),
  q("gl", "manifests", run("hptp_gl_manifests_total")),
  q("readstore", "writes", (d) => `sum by (collection) (increase(hptp_readstore_writes_total[${d}s]))`),
  q("recon", "reports", run("hptp_recon_reports_total")),
  q("recon", "checks", run("hptp_recon_checks_total")),
  // the (transit, day)s due without an object, for the object most behind: the backlog in days
  q("recon", "days_pending", "max(hptp_recon_days_pending)"),
  // accounts held back from a day's checks, by cause (ledger_day_end, readstore_pending, gl_manifest)
  q("recon", "held", "sum by (cause) (hptp_recon_held_accounts)"),
  q("recon", "pass_p99", "histogram_quantile(0.99, sum by (le) (rate(hptp_recon_pass_seconds_bucket[5m])))"),
  // created on the first discrepancy, so raw and not increase(): each run's stack is fresh
  q("recon", "discrepancies", "sum(hptp_recon_discrepancies_total) or vector(0)"),
  ...stageQueries(),
  ...CONSUMERS.map((c) => q("consume", c, `sum(rate(hptp_${c}_events_total[10s]))`)),
];

export const keyOf = (query: Query): string => `${query.node}.${query.field}`;

export function buildQuery(query: Query, ctx: QueryContext): string {
  const secs = ctx.runStartedAtMs === undefined ? 1 : Math.max(1, Math.round((ctx.nowMs - ctx.runStartedAtMs) / 1000));
  return query.promql(secs);
}

function parseVector(json: unknown): Sample[] | null {
  const j = json as { status?: unknown; data?: { resultType?: unknown; result?: unknown } } | null;
  if (!j || j.status !== "success" || !Array.isArray(j.data?.result)) return null;
  const out: Sample[] = [];
  for (const r of j.data.result as Array<{ metric?: Record<string, string>; value?: [number, string] }>) {
    const v = Number(r.value?.[1]);
    if (!Number.isFinite(v)) continue; // NaN (e.g. a quantile of nothing) is no value
    out.push({ labels: r.metric ?? {}, value: v });
  }
  return out;
}

/** One instant query with its own timeout; null on any failure. */
async function one(base: string, promql: string, timeoutMs: number, fetchImpl: FetchFn): Promise<Sample[] | null> {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(), timeoutMs);
  try {
    const res = await fetchImpl(`${base}/api/v1/query?query=${encodeURIComponent(promql)}`, { signal: ac.signal });
    if (!res.ok) return null;
    return parseVector(await res.json());
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

/** Sends every query in parallel; a failed or timed-out query is null. */
export async function poll(
  base = "/prom",
  ctx: QueryContext = { runStartedAtMs: undefined, nowMs: Date.now() },
  timeoutMs = 500,
  fetchImpl: FetchFn = (url, init) => fetch(url, init),
): Promise<PollResult> {
  const entries = await Promise.all(
    QUERIES.map(async (query) => [keyOf(query), await one(base, buildQuery(query, ctx), timeoutMs, fetchImpl)] as const),
  );
  return Object.fromEntries(entries);
}
