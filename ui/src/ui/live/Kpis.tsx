import { useRun } from "../../store/run";
import { DASH, fmt, fmtMs, recentRate } from "./format";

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
      <Tile label="accepted/s" value={snap ? fmt(recentRate(snap.throughput.accepted_per_s)) : DASH} color="var(--text-cyan)" source="harness Snapshot.throughput.accepted_per_s, 5 s mean" />
      <Tile label="p99 accept" value={fmtMs(snap?.latency_ms.accept.p99)} color="var(--text-lime)" source="harness Snapshot.latency_ms.accept" />
      <Tile label="p99 publish" value={fmtMs(snap?.latency_ms.publish.p99)} color="var(--text-lime)" source="harness Snapshot.latency_ms.publish" />
      <Tile label="queue depth" value={fmt(depth)} color={depth !== null && depth > 2000 ? "var(--text-magenta)" : depth !== null && depth > 300 ? "var(--text-amber)" : "var(--text-cyan)"} source="harness Snapshot.queue (pgmq.metrics)" />
      <Tile label="max consumer lag" value={fmt(maxLag)} color={maxLag !== null && maxLag > 50000 ? "var(--text-magenta)" : "var(--text-amber)"} source="harness Snapshot.lag" />
      <Tile label="day" value={snap?.day ?? DASH} color="var(--text-magenta)" source="harness Snapshot.day" />
    </div>
  );
}
