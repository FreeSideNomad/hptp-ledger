import { useRun } from "../../store/run";
import { answered, decidedSeries } from "../../api/types";
import { rate } from "../../stair/plan";
import { DASH, fmt, fmtMs, queueLevel, recentRate } from "./format";

function Tile({ label, value, color, source }: { label: string; value: string; color: string; source: string }) {
  return (
    <section className="kpi" aria-label={`KPI ${label}`}>
      <div className="label">{label}</div>
      <div className="value" style={{ color }}>{value}</div>
      <div className="src">source: {source}</div>
    </section>
  );
}

/** The KPI strip: every figure is the harness's, from the newest `Snapshot`. */
export function Kpis() {
  const snap = useRun((s) => s.snapshots.at(-1));
  const lags = snap ? [snap.lag.readstore, snap.lag.gl, snap.lag.archiver].filter((n): n is number => n !== null) : [];
  const maxLag = lags.length > 0 ? Math.max(...lags) : null; // null until a lag is sampled
  const depth = snap?.queue.depth ?? null;
  return (
    <div className="kpis">
      <Tile label="published/s" value={snap ? fmt(recentRate(snap.throughput.published_per_s)) : DASH} color="var(--text-cyan)" source="harness Snapshot.throughput.published_per_s, 5 s mean" />
      <Tile label="decided/s" value={snap ? fmt(recentRate(decidedSeries(snap))) : DASH} color="var(--text-cyan)" source="harness Snapshot.throughput.decided_per_s, 5 s mean" />
      <Tile label="p99 answer" value={fmtMs(snap ? answered(snap).p99 : undefined)} color="var(--text-lime)" source="harness Snapshot.latency_ms.answered" />
      <Tile label="p99 publish" value={fmtMs(snap?.latency_ms.publish.p99)} color="var(--text-lime)" source="harness Snapshot.latency_ms.publish" />
      {snap?.staircase
        // a staircase runs on mechanism A, whose queue stays at 0: the step's offered rate instead
        ? <Tile label="offered/s" value={snap.staircase.current_step === null ? DASH : fmt(rate(snap.staircase.plan, snap.staircase.current_step))} color="var(--text-main)" source="harness Snapshot.staircase (the step under way)" />
        // the batch queue's messages, one per open partition: amber above 2 batches' worth, magenta above 8
        : <Tile label="queue depth" value={fmt(depth)} color={`var(--text-${queueLevel(depth)})`} source="harness Snapshot.queue (pgmq.metrics)" />}
      <Tile label="max consumer lag" value={fmt(maxLag)} color={maxLag !== null && maxLag > 50000 ? "var(--text-magenta)" : "var(--text-amber)"} source="harness Snapshot.lag" />
      <Tile label="day" value={snap?.day ?? DASH} color="var(--text-magenta)" source="harness Snapshot.day" />
    </div>
  );
}
