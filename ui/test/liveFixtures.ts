import { QUERIES, keyOf, type PollResult, type Sample } from "../src/prom/queries";
import type { Snapshot, Status } from "../src/api/types";
import { fixture } from "./fixtures";

/**
 * The recorded snapshot with its two rate series widened to 8 s ending in the two partial buckets
 * the harness always sends (current second, broker lag): 5 complete seconds of 830 published/s and
 * 841 accepted/s, then [.., 0, 0].
 */
export const baseSnapshot = async (): Promise<Snapshot> => {
  const b = await fixture<Snapshot>("runs-id-metrics.json");
  const t0 = 1796811705;
  const series = (v: number): Array<[number, number]> => Array.from({ length: 8 }, (_, i) => [t0 + i, i < 6 ? v : 0]);
  return { ...b, throughput: { ...b.throughput, published_per_s: series(830), accepted_per_s: series(841) } };
};
export const baseStatus = () => fixture<Status>("runs-id.json");

const s = (value: number, labels: Record<string, string> = {}): Sample => ({ labels, value });

/** Every query key null: Prometheus unreachable or the metrics profile off. */
export const promOff = (): PollResult => Object.fromEntries(QUERIES.map((q) => [keyOf(q), null]));

/** A plausible answer for every key, four workers; worker 3 is nearly idle. */
export const promOn = (): PollResult => ({
  ...promOff(),
  "intake.by_status": [s(830, { status: "202" }), s(1.5, { status: "400" }), s(0.5, { status: "409" }), s(0.25, { status: "500" })],
  "workers.commands_per_s": [1, 2, 3, 4].map((n) => s(200 + n, { worker: String(n) })),
  "workers.busy": [s(0.8, { worker: "1" }), s(0.6, { worker: "2" }), s(0.03, { worker: "3" }), s(0.5, { worker: "4" })],
  "workers.p99_s": [1, 2, 3, 4].map((n) => s(0.004 * n, { worker: String(n) })),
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
});

/** promOn with its worker queries as `perContainer` workers (labelled 1..n) in each of `instances`. */
export const promContainers = (instances: string[], perContainer: number): PollResult => {
  const each = (f: (i: number, n: number) => number) => instances.flatMap((instance, i) =>
    Array.from({ length: perContainer }, (_, w) => s(f(i, w + 1), { instance, job: "ledger", worker: String(w + 1) })));
  return {
    ...promOn(),
    "workers.commands_per_s": each((i, n) => 100 * (i + 1) + n),
    "workers.busy": each(() => 0.5),
    "workers.p99_s": each((i, n) => 0.001 * (10 * (i + 1) + n)),
  };
};
