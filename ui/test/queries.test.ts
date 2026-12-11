import { afterEach, describe, expect, test } from "bun:test";
import { QUERIES, poll, buildQuery, keyOf } from "../src/prom/queries";

let stub: ReturnType<typeof Bun.serve> | undefined;
afterEach(() => { stub?.stop(true); stub = undefined; });

const vector = (value: number, labels: Record<string, string> = {}) => ({
  status: "success", data: { resultType: "vector", result: [{ metric: labels, value: [1765275312, String(value)] }] },
});

describe("queries", () => {
  test("every query is keyed by node and field and uses the spec's metric names", () => {
    const text = QUERIES.map((q) => buildQuery(q, { runStartedAtMs: 0, nowMs: 60_000 })).join("\n");
    for (const m of [
      "hptp_batch_lines_total", "hptp_batch_failed_lines_total", "hptp_batch_lock_retries_total",
      "hptp_batch_pass_restarts_total", "hptp_batch_group_seconds_bucket", "hptp_batch_group_seconds_sum", "hptp_batches",
      "hptp_batch_partitions_open", "hptp_batch_partitions_parked", "hptp_batch_partition_stalled_seconds",
      "hptp_batch_lines_uploaded_total", "hptp_batch_workers",
      "hptp_intake_requests_total", "hptp_rolls_total", "kafka_topic_partition_current_offset",
      "pg_stat_user_tables_n_live_tup", "pg_stat_database_xact_commit",
      // postgres_exporter v0.21.1 names the collector replication_slots (plural)
      "pg_replication_slots_slot_current_wal_lsn", "pg_replication_slots_slot_confirmed_flush_lsn",
      "debezium_metrics_TotalNumberOfEventsSeen", "debezium_metrics_MilliSecondsBehindSource",
      "hptp_archiver_objects_total", "hptp_archiver_bytes_total", "hptp_gl_lines_total", "hptp_gl_manifests_total",
      "hptp_readstore_writes_total", "hptp_recon_reports_total", "hptp_recon_checks_total", "hptp_recon_days_pending",
      "hptp_recon_held_accounts", "hptp_recon_pass_seconds_bucket", "hptp_recon_discrepancies_total",
    ]) expect(text).toContain(m);
    expect(new Set(QUERIES.map((q) => `${q.node}.${q.field}`)).size).toBe(QUERIES.length);
  });
  test("the recon queries: held by cause, pass p99, discrepancies raw (the counter is created lazily)", () => {
    const ctx = { runStartedAtMs: 0, nowMs: 60_000 };
    const q = (k: string) => buildQuery(QUERIES.find((x) => `${x.node}.${x.field}` === k)!, ctx);
    expect(q("recon.held")).toBe("sum by (cause) (hptp_recon_held_accounts)");
    expect(q("recon.pass_p99")).toBe("histogram_quantile(0.99, sum by (le) (rate(hptp_recon_pass_seconds_bucket[5m])))");
    expect(q("recon.discrepancies")).toBe("sum(hptp_recon_discrepancies_total) or vector(0)");
    expect(q("recon.discrepancies")).not.toContain("increase");
  });
  test("the postgres and debezium queries are scoped and rated", () => {
    const ctx = { runStartedAtMs: 0, nowMs: 60_000 };
    const q = (k: string) => buildQuery(QUERIES.find((x) => `${x.node}.${x.field}` === k)!, ctx);
    expect(q("postgres.live_rows")).toBe('pg_stat_user_tables_n_live_tup{schemaname="public",relname=~"account|ledger_entry|command_outcome"}');
    expect(q("postgres.commits_per_s")).toBe('rate(pg_stat_database_xact_commit{datname="ledger"}[10s])');
    expect(q("debezium.events_per_s")).toBe("rate(debezium_metrics_TotalNumberOfEventsSeen[10s])");
  });
  test("the batch queries: rates by status, reason and instance; restarts over the run; gauges by max", () => {
    const ctx = { runStartedAtMs: 0, nowMs: 60_000 };
    const q = (k: string) => buildQuery(QUERIES.find((x) => `${x.node}.${x.field}` === k)!, ctx);
    expect(q("batch.failed_per_s")).toBe("sum by (reason) (rate(hptp_batch_failed_lines_total[10s]))");
    expect(q("batch.lock_retries_per_s")).toBe("sum(rate(hptp_batch_lock_retries_total[10s]))");
    expect(q("batch.pass_restarts")).toBe("sum by (cause) (increase(hptp_batch_pass_restarts_total[60s]))");
    expect(q("batch.group_p99_s")).toBe("histogram_quantile(0.99, sum by (instance, le) (rate(hptp_batch_group_seconds_bucket[30s])))");
    expect(q("batch.uploaded_per_s")).toBe("sum(rate(hptp_batch_lines_uploaded_total[10s]))");
    expect(q("batch.workers")).toBe("max by (instance) (hptp_batch_workers)");
    expect(q("batch.batches")).toBe("max by (state) (hptp_batches)");
    expect(q("batch.partitions_open")).toBe("max(hptp_batch_partitions_open)");
    expect(q("batch.partitions_parked")).toBe("max(hptp_batch_partitions_parked)");
    expect(q("batch.stalled_s")).toBe("max(hptp_batch_partition_stalled_seconds)");
    expect(q("batch.busy")).toBe("sum by (instance) (rate(hptp_batch_group_seconds_sum[10s]))");
    expect(q("intake.by_status")).toBe("sum by (status) (rate(hptp_intake_requests_total[10s]))");
    expect(q("rolls.by")).toBe("sum by (by) (rate(hptp_rolls_total[10s]))");
  });
  test("the batch queries replace the worker queries", () => {
    const keys = QUERIES.map(keyOf);
    for (const k of ["batch.lines_per_s", "batch.failed_per_s", "batch.lock_retries_per_s", "batch.pass_restarts",
                     "batch.group_p99_s", "batch.batches", "batch.partitions_open", "batch.partitions_parked",
                     "batch.stalled_s", "batch.busy", "batch.uploaded_per_s", "batch.workers"])
      expect(keys).toContain(k);
    for (const k of ["workers.commands_per_s", "workers.busy", "workers.p99_s", "stages.worker", "stages.worker_p99", "stages.worker_count"])
      expect(keys).not.toContain(k);
    expect(QUERIES.find((q) => keyOf(q) === "batch.lines_per_s")!.promql(60))
      .toBe("sum by (status) (rate(hptp_batch_lines_total[10s]))");
    // no query reads the per-command queue's worker metrics any more
    const text = QUERIES.map((q) => q.promql(60)).join("\n");
    expect(text).not.toContain("hptp_worker_commands_total");
    expect(text).not.toContain("hptp_worker_handle_seconds");
  });
  test("increase() uses the run's duration in seconds, from its start time", () => {
    const q = QUERIES.find((x) => `${x.node}.${x.field}` === "archiver.objects")!;
    expect(buildQuery(q, { runStartedAtMs: 1_000_000, nowMs: 1_000_000 + 125_400 })).toContain("[125s]");
    expect(buildQuery(q, { runStartedAtMs: undefined, nowMs: 5_000 })).toContain("[1s]");
  });
});

describe("poll", () => {
  test("returns a value per query", async () => {
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: (req) => {
      expect(new URL(req.url).pathname).toBe("/api/v1/query");
      return Response.json(vector(7, { worker: "1" }));
    } });
    const out = await poll(`http://127.0.0.1:${stub.port}`, { runStartedAtMs: 0, nowMs: 60_000 });
    expect(Object.keys(out).sort()).toEqual(QUERIES.map((q) => `${q.node}.${q.field}`).sort());
    for (const v of Object.values(out)) expect(v).toEqual([{ labels: { worker: "1" }, value: 7 }]);
  });

  test("one query timing out (over 500 ms) is null and the rest have values", async () => {
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", idleTimeout: 30, fetch: async (req) => {
      const q = new URL(req.url).searchParams.get("query")!;
      if (q.includes("hptp_rolls_total")) await Bun.sleep(1500);
      return Response.json(vector(1));
    } });
    const t0 = performance.now();
    const out = await poll(`http://127.0.0.1:${stub.port}`, { runStartedAtMs: 0, nowMs: 60_000 });
    expect(performance.now() - t0).toBeLessThan(1300);
    expect(out["rolls.by"]).toBeNull();
    expect(out["intake.by_status"]).not.toBeNull();
    expect(Object.values(out).filter((v) => v === null).length).toBe(1);
  });

  test("Prometheus down returns all null", async () => {
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response("") });
    const port = stub.port; stub.stop(true); stub = undefined;
    const out = await poll(`http://127.0.0.1:${port}`, { runStartedAtMs: 0, nowMs: 60_000 });
    expect(Object.keys(out).length).toBe(QUERIES.length);
    expect(Object.values(out).every((v) => v === null)).toBe(true);
  });

  test("an error status or a non-success body is null", async () => {
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: (req) => {
      const q = new URL(req.url).searchParams.get("query")!;
      if (q.includes("hptp_rolls_total")) return Response.json({ status: "error", error: "bad" });
      if (q.includes("hptp_gl_lines_total")) return new Response("boom", { status: 500 });
      return Response.json(vector(1));
    } });
    const out = await poll(`http://127.0.0.1:${stub.port}`, { runStartedAtMs: 0, nowMs: 60_000 });
    expect(out["rolls.by"]).toBeNull();
    expect(out["gl.lines"]).toBeNull();
    expect(out["intake.by_status"]).not.toBeNull();
  });
});
