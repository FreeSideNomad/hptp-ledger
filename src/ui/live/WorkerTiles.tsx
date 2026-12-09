import type { PollResult } from "../../prom/queries";
import { byLabel, fmtMs, fmtRate } from "./format";

export function busyShare(rate: number | null): { share: number | null; idle: boolean } {
  return rate === null ? { share: null, idle: false } : { share: rate, idle: rate < 0.05 };
}

/** Worker labels found in the three worker queries, in numeric order. */
export function workerIds(v: PollResult): string[] {
  const ids = new Set<string>();
  for (const k of ["workers.commands_per_s", "workers.busy", "workers.p99_s"])
    for (const id of byLabel(v[k], "worker").keys()) ids.add(id);
  return [...ids].sort((a, b) => Number(a) - Number(b) || a.localeCompare(b));
}

/** One tile per `worker` label: commands/s, p99 handle time, a busy bar. */
export function WorkerTiles({ values }: { values: PollResult }) {
  const rate = byLabel(values["workers.commands_per_s"], "worker");
  const busy = byLabel(values["workers.busy"], "worker");
  const p99 = byLabel(values["workers.p99_s"], "worker");
  return (
    <div className="workers">
      {workerIds(values).map((id) => {
        const { share, idle } = busyShare(busy.get(id) ?? null);
        const color = idle ? "var(--text-muted)" : "var(--text-cyan)";
        const p = p99.get(id);
        return (
          <div key={id} role="group" aria-label={`worker ${id}`} className="wtile" style={{ borderColor: color, color: "var(--text-main)" }}>
            <div style={{ color, fontWeight: 700 }}>W{id}{idle ? <> <span>idle</span></> : null}</div>
            <div>{fmtRate(rate.get(id) ?? null)}</div>
            <div className="k">p99 {fmtMs(p === undefined ? null : p * 1000)}</div>
            {share === null ? null : (
              <div className="bar" style={{ color }}>
                <div role="meter" aria-label={`worker ${id} busy share`} aria-valuemin={0} aria-valuemax={1} aria-valuenow={Math.min(1, share)}
                  style={{ width: `${Math.round(Math.min(1, share) * 100)}%` }} />
              </div>
            )}
          </div>
        );
      })}
    </div>
  );
}
