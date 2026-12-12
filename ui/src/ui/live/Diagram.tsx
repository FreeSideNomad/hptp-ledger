import type { ReactNode } from "react";
import { useProm } from "../../store/prom";
import { useRun } from "../../store/run";
import { answered, decidedSeries, type Snapshot } from "../../api/types";
import { Edge } from "./Edge";
import { Node, Row, type Box } from "./Node";
import { BatchTiles, TILE_GRID, batchInstances, tilesHeight } from "./BatchTiles";
import { DASH, byLabel, fmt, fmtBytes, fmtMs, fmtRate, fmtSeconds, queueLevel, recentRate, sum, topLabel, where, type Samples } from "./format";

const C = { cyan: "var(--cyan)", lime: "var(--lime)", magenta: "var(--magenta)", amber: "var(--amber)" };
const T = { cyan: "var(--text-cyan)", lime: "var(--text-lime)", magenta: "var(--text-magenta)", amber: "var(--text-amber)", muted: "var(--text-muted)" };
const W = 1240;
const CONSUMER_X = [20, 270, 520, 770, 1020];
/** A consumer node: title, sub, lag, consume rate and one more row. */
const CONSUMER_H = 128;
/** The recon causes a held account can have (crates/recon `Cause`, those it emits). */
const HELD_CAUSES = 3;
/** Reconciliation's rows: days pending, held (one per cause at most), pass p99, discrepancies, two output lags. */
const RECON_H = 18 + 36 + (HELD_CAUSES + 5) * 18 + 20;

/** Height of a store node from its row count: padding, title and sub line, rows, and the "metrics off" line. */
const storeH = (rows: number) => 18 + 36 + rows * 18 + 20;

const lagColor = (n: number | null) => (n !== null && n > 50000 ? T.magenta : n !== null && n > 5000 ? T.amber : T.lime);
const isNull = (...s: Samples[]) => s.every((x) => !x);
/** The HTTP statuses of a decided command: accepted, opened, rejected. */
const DECIDED = ["200", "201", "422"];

/** The component diagram: SVG edges and HTML nodes at fixed coordinates, 1240 px wide. */
/** The driver node's subtitle: the run's intake, and whether it runs a staircase. */
export function driverLabel(intake: Snapshot["intake"], stair: boolean): string {
  switch (intake) {
    case "batch": return "batch files";
    case "mixed": return stair ? "staircase + batch files" : "online + batch files";
    default: return stair ? "open-loop staircase" : "online commands";
  }
}

export function Diagram() {
  const v = useProm((s) => s.values);
  const snap: Snapshot | undefined = useRun((s) => s.snapshots.at(-1));

  // one tile per batch-worker container (an `instance` of batch.busy)
  const instances = batchInstances(v);
  const dy = tilesHeight(instances.length) - TILE_GRID.regular.pitch; // the block's base height holds one regular row
  const consY = 500 + dy, storeY = consY + RECON_H + 40;
  const H = storeY + storeH(4) + 20;

  const decidedRate = snap ? recentRate(decidedSeries(snap)) : null;
  const publishedRate = snap ? recentRate(snap.throughput.published_per_s) : null;
  const status = v["intake.by_status"];
  // A decides each command in the request: its answers are 200 (accepted), 201 (opened), 422 (rejected)
  const decided = status ? DECIDED.reduce((a, c) => a + (where(status, "status", c) ?? 0), 0) : null;
  // lines decided per second by the batch workers, every status
  const workerRate = sum(v["batch.lines_per_s"]);
  // lines loaded into batches per second (new uploads only): the API to batch queue edge
  const uploadedRate = sum(v["batch.uploaded_per_s"]);
  const rolls = sum(v["rolls.by"]);
  // events/s into the topic: Prometheus when it answers, the harness's published/s otherwise
  const kafkaIn = sum(v["kafka.in_per_s"]) ?? publishedRate;

  const wkBox: Box = { x: 690, y: 20, w: 280, h: 200 + dy };
  const sweepBox: Box = { x: 690, y: 240 + dy, w: 280, h: 78 };
  const pgBox: Box = { x: 1010, y: 20, w: 210, h: 298 + dy };
  const debBox: Box = { x: 1010, y: 354 + dy, w: 210, h: 110 };
  const kafkaBox: Box = { x: 560, y: 354 + dy, w: 350, h: 110 };

  const edges: Array<{ d: string; color: string; rate: number | null }> = [
    { d: "M210 90 L250 90", color: C.cyan, rate: decidedRate },
    { d: "M420 90 L460 90", color: C.cyan, rate: uploadedRate },
    { d: "M650 90 L690 90", color: C.cyan, rate: workerRate },
    { d: "M970 110 L1010 110", color: C.lime, rate: workerRate },
    { d: `M970 ${278 + dy} L1010 ${278 + dy}`, color: C.lime, rate: rolls },
    { d: `M1115 ${318 + dy} L1115 ${354 + dy}`, color: C.magenta, rate: kafkaIn },
    { d: `M1010 ${409 + dy} L910 ${409 + dy}`, color: C.magenta, rate: kafkaIn },
    // Kafka to each node that reads it: not reconciliation (CONSUMER_X[3]), which queries the stores
    ...CONSUMER_X.filter((_, i) => i !== 3).map((x) => ({ d: `M735 ${464 + dy} C735 ${494 + dy}, ${x + 100} ${484 + dy}, ${x + 100} ${consY}`, color: C.magenta, rate: kafkaIn })),
    // each stream consumer to its store, at Kafka's rate: not reconciliation, which writes a few
    // objects a day (its reports bucket node shows the counts) and has no rate to animate by
    ...CONSUMER_X.slice(0, 3).map((x) => ({ d: `M${x + 100} ${consY + CONSUMER_H} L${x + 100} ${storeY}`, color: C.amber, rate: kafkaIn })),
  ];

  const label = (x: number, y: number, text: string, color: string): ReactNode => (
    <div key={text + x} aria-hidden="true" className="edge-label" style={{ left: x, top: y, color }}>{text}</div>
  );

  const rows3 = byLabel(v["postgres.live_rows"], "relname");
  const writes = byLabel(v["readstore.writes"], "collection");
  const q = (k: string) => v[k];
  const rate = (consumer: string) => fmtRate(sum(v[`consume.${consumer}`]));
  const off = (...keys: string[]) => isNull(...keys.map(q));
  const val = (k: string, f: (n: number | null) => string) => f(sum(q(k)));

  const lag = snap?.lag, outLag = snap?.output_lag_s;
  const held = (q("recon.held") ?? []).filter((x) => x.value > 0);
  const discrepancies = sum(q("recon.discrepancies"));
  const byRoll = (by: string) => fmtRate(where(v["rolls.by"], "by", by));
  const bad = status ? status.filter((x) => ["400", "404", "409"].includes(x.labels.status ?? "")).reduce((a, x) => a + x.value, 0) : null;
  const parked = sum(q("batch.partitions_parked"));
  const failed = sum(q("batch.failed_per_s"));
  const failedTop = topLabel(q("batch.failed_per_s"), "reason");
  const stalled = sum(q("batch.stalled_s"));
  // the gauge when Prometheus answers; the harness's own sample of the database otherwise
  const open = sum(q("batch.partitions_open")) ?? snap?.queue.partitions_open ?? null;
  const BATCH_KEYS = ["batch.lines_per_s", "batch.failed_per_s", "batch.uploaded_per_s", "batch.lock_retries_per_s", "batch.pass_restarts", "batch.batches",
    "batch.partitions_open", "batch.partitions_parked", "batch.stalled_s"];
  const serverErr = status ? status.filter((x) => (x.labels.status ?? "").startsWith("5")).reduce((a, x) => a + x.value, 0) : null;

  return (
    <div className="diagram-wrap">
      <div className="legend">
        <span>
          <span style={{ color: T.cyan }}>━</span> commands <span style={{ color: T.lime }}>━</span> SQL writes{" "}
          <span style={{ color: T.magenta }}>━</span> events <span style={{ color: T.amber }}>━</span> consumer writes
        </span>
        <span>{snap ? `${snap.day ?? DASH} · ${snap.phase ?? DASH}` : "no snapshot yet"}</span>
      </div>
      <div className="diagram" style={{ height: H }}>
        {edges.map((e, i) => <Edge key={i} d={e.d} color={e.color} rate={e.rate} width={W} height={H} />)}
        {label(208, 100, fmtRate(decidedRate), T.cyan)}
        {label(1122, 322 + dy, "WAL", T.magenta)}
        {label(920, 372 + dy, fmtRate(kafkaIn), T.magenta)}

        <Node name="hptp-load driver" title="hptp-load driver" sub={driverLabel(snap?.intake, !!snap?.staircase)} color={T.cyan} glow box={{ x: 20, y: 20, w: 190, h: 140 }}>
          <Row k="decided/s" v={snap ? fmt(decidedRate) : DASH} />
          <Row k="p99 answer" v={fmtMs(snap ? answered(snap).p99 : undefined)} />
        </Node>

        <Node name="intake API" title="intake API" sub="hptp-ledger :8080" color={T.cyan} box={{ x: 250, y: 20, w: 170, h: storeH(4) }} off={off("intake.by_status", "batch.uploaded_per_s")}>
          <Row k="decided/s" v={fmtRate(decided)} />
          <Row k="batch lines in/s" v={val("batch.uploaded_per_s", fmtRate)} />
          <Row k="400/404/409" v={bad === null ? DASH : fmtRate(bad)} />
          <Row k="5xx/s" v={serverErr === null ? DASH : fmtRate(serverErr)} />
        </Node>

        <Node name="batch queue" title="batch queue" sub="batch" color={T[queueLevel(open)]} glow
          box={{ x: 460, y: 20, w: 190, h: storeH(10) }} off={off(...BATCH_KEYS)}>
          <Row k="messages" v={snap ? fmt(snap.queue.depth) : DASH} />
          <Row k="queued batches" v={fmt(where(q("batch.batches"), "state", "queued"))} />
          <Row k="open partitions" v={fmt(open)} bold />
          {/* each parked partition waits for an operator's resume */}
          <Row k="parked partitions" v={fmt(parked)} color={parked !== null && parked > 0 ? T.magenta : undefined} bold={parked !== null && parked > 0} />
          <Row k="lines/s" v={fmtRate(workerRate)} />
          {/* failed lines per second, and the most frequent reason among them */}
          <Row k="failed/s" v={fmtRate(failed)} color={failed !== null && failed > 0 ? T.amber : undefined} />
          <Row k="top reason" v={failed === null ? DASH : failedTop ?? "none"} color={failedTop ? T.amber : undefined} />
          <Row k="lock retries/s" v={val("batch.lock_retries_per_s", fmtRate)} />
          <Row k="pass restarts" v={val("batch.pass_restarts", fmt)} />
          <Row k="stalled s" v={fmt(stalled)} color={stalled !== null && stalled > 300 ? T.magenta : stalled !== null && stalled > 60 ? T.amber : undefined} />
        </Node>

        <Node name="batch workers" title={`batch-worker × ${off("batch.busy") ? DASH : instances.length}`}
          sub="BATCH_WORKERS each · a lease per partition" color={T.cyan} glow box={wkBox}
          off={off("batch.busy", "batch.group_p99_s")}>
          <BatchTiles values={v} />
        </Node>

        <Node name="day rolls" title="day rolls" sub="ledger::dayend::book" color={T.lime} box={sweepBox} off={off("rolls.by")}>
          <Row k="catch_up" v={byRoll("catch_up")} />
          <Row k="command" v={byRoll("command")} />
        </Node>

        <Node name="PostgreSQL" title="PostgreSQL" sub="ledger database" color={T.lime} glow box={pgBox}
          off={off("postgres.commits_per_s", "postgres.live_rows", "postgres.slot_lag_bytes")}>
          <Row k="commits/s" v={val("postgres.commits_per_s", fmtRate)} />
          <div className="rule" />
          <Row k="account" v={q("postgres.live_rows") ? fmt(rows3.get("account") ?? 0) : DASH} />
          <Row k="ledger_entry" v={q("postgres.live_rows") ? fmt(rows3.get("ledger_entry") ?? 0) : DASH} />
          <Row k="command_outcome" v={q("postgres.live_rows") ? fmt(rows3.get("command_outcome") ?? 0) : DASH} />
          <div className="rule" />
          <Row k="slot lag" v={val("postgres.slot_lag_bytes", fmtBytes)} />
        </Node>

        <Node name="Debezium" title="Debezium" sub="ledger-outbox" color={T.magenta} box={debBox} off={off("debezium.events_seen", "debezium.events_per_s", "debezium.behind_ms")}>
          <Row k="events seen" v={val("debezium.events_seen", fmt)} />
          <Row k="events/s" v={val("debezium.events_per_s", fmtRate)} />
          <Row k="behind source" v={val("debezium.behind_ms", fmtMs)} />
        </Node>

        <Node name="Kafka events" title="Kafka" sub={<>topic <code>events</code></>} color={T.magenta} glow box={kafkaBox} off={off("kafka.records", "kafka.in_per_s")}>
          <Row k="records" v={val("kafka.records", fmt)} bold />
          <Row k="in/s" v={q("kafka.in_per_s") ? fmtRate(sum(q("kafka.in_per_s"))) : DASH} />
        </Node>

        <Consumer x={CONSUMER_X[0]!} y={consY} name="archiver" title="archiver" sub="hptp-archiver · group archiver" lag={lag?.archiver} rate={rate("archiver")} />
        <Consumer x={CONSUMER_X[1]!} y={consY} name="GL" title="GL" sub="hptp-gl · group gl" lag={lag?.gl} rate={rate("gl")}>
          <Row k="output lag" v={fmtSeconds(outLag?.gl)} />
        </Consumer>
        <Consumer x={CONSUMER_X[2]!} y={consY} name="read store" title="read store" sub="hptp-readstore · group readstore" lag={lag?.readstore} rate={rate("readstore")} />
        <Node name="reconciliation" title="reconciliation" sub="hptp-recon · by query" color={T.magenta} box={{ x: CONSUMER_X[3]!, y: consY, w: 200, h: RECON_H }}
          off={off("recon.days_pending", "recon.held", "recon.pass_p99", "recon.discrepancies")}>
          <Row k="days pending" v={val("recon.days_pending", fmt)} />
          {!q("recon.held") ? <Row k="held" v={DASH} />
            : held.length === 0 ? <Row k="held: none" v="" />
            : held.map((x) => <Row key={x.labels.cause ?? ""} k={`held ${x.labels.cause ?? "?"}`} v={fmt(x.value)} color={T.amber} />)}
          <Row k="pass p99" v={val("recon.pass_p99", fmtSeconds)} />
          <Row k="discrepancies" v={fmt(discrepancies)} color={discrepancies !== null && discrepancies > 0 ? T.magenta : undefined} bold={discrepancies !== null && discrepancies > 0} />
          <Row k="output lag report" v={fmtSeconds(outLag?.recon_report)} />
          <Row k="output lag checks" v={fmtSeconds(outLag?.recon_checks)} />
        </Node>
        <Node name="harness observe" title="harness observe" sub="no group · assigns partitions" color={T.magenta} box={{ x: CONSUMER_X[4]!, y: consY, w: 200, h: CONSUMER_H }}>
          <Row k="expected" v={snap ? fmt(snap.findings.expected) : DASH} />
          <Row k="unexpected" v={snap ? fmt(snap.findings.unexpected) : DASH} color={snap && snap.findings.unexpected > 0 ? T.magenta : undefined} bold />
        </Node>

        <Node name="MinIO archive bucket" title="MinIO" sub="archive bucket" color={T.amber} borderColor="#ffc40066" box={{ x: CONSUMER_X[0]!, y: storeY, w: 200, h: storeH(2) }} off={off("archiver.objects", "archiver.bytes")}>
          <Row k="objects" v={val("archiver.objects", fmt)} />
          <Row k="bytes" v={val("archiver.bytes", fmtBytes)} />
        </Node>
        <Node name="GL schema + bucket" title="GL" sub="schema gl + GL bucket" color={T.amber} borderColor="#ffc40066" box={{ x: CONSUMER_X[1]!, y: storeY, w: 200, h: storeH(2) }} off={off("gl.lines", "gl.manifests")}>
          <Row k="gl.line rows" v={val("gl.lines", fmt)} />
          <Row k="manifests" v={val("gl.manifests", fmt)} />
        </Node>
        <Node name="MongoDB" title="MongoDB" sub="readstore" color={T.amber} borderColor="#ffc40066" box={{ x: CONSUMER_X[2]!, y: storeY, w: 200, h: storeH(4) }} off={off("readstore.writes")}>
          {["accounts", "postings", "rejections", "position_history"].map((c) => (
            <Row key={c} k={c} v={q("readstore.writes") ? fmt(writes.get(c) ?? 0) : DASH} />
          ))}
        </Node>
        <Node name="reports bucket" title="reports" sub="reports bucket" color={T.amber} borderColor="#ffc40066" box={{ x: CONSUMER_X[3]!, y: storeY, w: 200, h: storeH(2) }} off={off("recon.reports", "recon.checks")}>
          <Row k="reports" v={val("recon.reports", fmt)} />
          <Row k="checks" v={val("recon.checks", fmt)} />
        </Node>
      </div>
    </div>
  );

}

function Consumer({ x, y, name, title, sub, lag, rate, children }: { x: number; y: number; name: string; title: string; sub: string; lag: number | null | undefined; rate: ReactNode; children?: ReactNode }) {
  const l = lag ?? null;
  return (
    <Node name={name} title={title} sub={sub} color={T.magenta} box={{ x, y, w: 200, h: CONSUMER_H }} borderColor={l !== null && l > 50000 ? C.magenta : undefined}>
      <Row k="lag" v={fmt(lag)} color={lagColor(l)} bold />
      <Row k="consume" v={rate} />
      {children}
    </Node>
  );
}
