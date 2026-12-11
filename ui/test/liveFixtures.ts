import { QUERIES, keyOf, type PollResult, type Sample } from "../src/prom/queries";
import { isSnapshot, type Snapshot, type Status } from "../src/api/types";
import { fixture } from "./fixtures";

/**
 * The recorded snapshot with its two rate series widened to 8 s ending in the two partial buckets
 * the harness always sends (current second, broker lag): 5 complete seconds of 830 published/s and
 * 841 accepted/s, then [.., 0, 0].
 */
export const baseSnapshot = async (): Promise<Snapshot> => {
  const b = await fixture<Snapshot>("runs-id-metrics.json");
  // the recording has the old `queue.parked`: the guard reads it as `partitions_open`, as the client does
  if (!isSnapshot(b)) throw new Error("runs-id-metrics.json is not a snapshot");
  const t0 = 1796811705;
  const series = (v: number): Array<[number, number]> => Array.from({ length: 8 }, (_, i) => [t0 + i, i < 6 ? v : 0]);
  return { ...b, throughput: { ...b.throughput, published_per_s: series(830), accepted_per_s: series(841) } };
};
export const baseStatus = () => fixture<Status>("runs-id.json");

const s = (value: number, labels: Record<string, string> = {}): Sample => ({ labels, value });

/** Every query key null: Prometheus unreachable or the metrics profile off. */
export const promOff = (): PollResult => Object.fromEntries(QUERIES.map((q) => [keyOf(q), null]));

/** A plausible answer for every key; one batch-worker container of 8 workers, 5.6 busy (70%). */
export const promOn = (): PollResult => ({
  ...promOff(),
  "intake.by_status": [s(780, { status: "200" }), s(20, { status: "201" }), s(30, { status: "422" }), s(1.5, { status: "400" }), s(0.5, { status: "409" }), s(0.25, { status: "500" })],
  "batch.lines_per_s": [s(900, { status: "accepted" }), s(40, { status: "rejected" }), s(2, { status: "failed" })],
  "batch.failed_per_s": [s(2, { reason: "lock_contention" })],
  "batch.lock_retries_per_s": [s(5, {})],
  "batch.pass_restarts": [s(1, { cause: "global" })],
  "batch.group_p99_s": [s(0.031, { instance: "10.0.0.5:9100" })],
  "batch.uploaded_per_s": [s(1200, {})],
  "batch.workers": [s(8, { instance: "10.0.0.5:9100" })],
  "batch.batches": [s(1, { state: "queued" }), s(3, { state: "finished" })],
  "batch.partitions_open": [s(17, {})],
  "batch.partitions_parked": [s(1, {})],
  "batch.stalled_s": [s(0, {})],
  "batch.busy": [s(5.6, { instance: "10.0.0.5:9100" })],
  "rolls.by": [s(0.2, { by: "catch_up" }), s(1.5, { by: "command" })],
  "postgres.commits_per_s": [s(1700)],
  "postgres.live_rows": [s(1000, { relname: "account" }), s(52000, { relname: "ledger_entry" }), s(26000, { relname: "command_outcome" })],
  "postgres.slot_lag_bytes": [s(4096)],
  "debezium.events_seen": [s(26000)],
  "debezium.events_per_s": [s(830)],
  "debezium.behind_ms": [s(35)],
  "kafka.records": [s(25900)],
  "kafka.in_per_s": [s(830)],
  "archiver.objects": [s(12)],
  "archiver.bytes": [s(3_400_000)],
  "gl.lines": [s(51000)],
  "gl.manifests": [s(8)],
  "readstore.writes": [s(1000, { collection: "accounts" }), s(25000, { collection: "postings" }), s(30, { collection: "rejections" }), s(900, { collection: "position_history" })],
  "recon.reports": [s(4)],
  "recon.checks": [s(9)],
  "recon.days_pending": [s(2)],
  "recon.held": [s(3, { cause: "readstore_pending" }), s(0, { cause: "gl_manifest" })],
  "recon.pass_p99": [s(0.25)],
  "recon.discrepancies": [s(0)],
  // stage seconds per second over the last 30 s, and p99 in seconds
  "stages.api": [s(40, { stage: "request" }), s(8, { stage: "prepare" }), s(12, { stage: "execute" }), s(10, { stage: "send" })],
  "stages.api_p99": [s(0.5, { stage: "request" }), s(0.02, { stage: "prepare" }), s(0.03, { stage: "execute" }), s(0.04, { stage: "send" })],
  "stages.worker_inner": [
    s(0.4, { instance: "10.0.0.5:9100", stage: "begin" }), s(0.8, { instance: "10.0.0.5:9100", stage: "lock_account" }),
    s(0.4, { instance: "10.0.0.5:9100", stage: "commit" }),
  ],
  "stages.worker_inner_p99": [s(0.09, { instance: "10.0.0.5:9100", stage: "lock_account" })],
  "stages.gl": [["wait", 0.1], ["gather", 0.3], ["apply", 0.05], ["store", 0.4], ["commit", 0.05], ["write_days", 0.02]].map(([stage, n]) => s(n as number, { stage: stage as string })),
  "stages.gl_p99": [s(0.2, { stage: "store" })],
  "stages.readstore": [s(0.05, { stage: "wait" }), s(0.2, { stage: "gather" }), s(0.1, { stage: "load" }), s(0.1, { stage: "apply" }),
    s(0.3, { stage: "write", collection: "accounts" }), s(0.2, { stage: "write", collection: "postings" }), s(0.05, { stage: "store_offset" })],
  "stages.readstore_p99": [s(0.004, { stage: "write" })],
  "stages.archiver": [s(0.2, { stage: "batch_open" }), s(0.1, { stage: "put" }), s(0.01, { stage: "commit" })],
  "stages.archiver_p99": [s(0.3, { stage: "put" })],
  "consume.archiver": [s(410)], "consume.gl": [s(820)], "consume.readstore": [s(1234)],
});

/** promOn with one batch-worker container of 8 workers per instance, a share of 0.5 + 0.1 × its
 *  index busy, and a p99 of (10 + its index) ms. */
export const promContainers = (instances: string[]): PollResult => ({
  ...promOn(),
  "batch.busy": instances.map((instance, i) => s(8 * (0.5 + 0.1 * i), { instance, job: "ledger" })),
  "batch.workers": instances.map((instance) => s(8, { instance, job: "ledger" })),
  "batch.group_p99_s": instances.map((instance, i) => s((10 + i) / 1000, { instance })),
});
