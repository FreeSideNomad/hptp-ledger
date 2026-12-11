import type { PollResult } from "../../prom/queries";
import { fmtMs, sum } from "./format";

/** A busy share and whether it is idle (below 0.05). */
export function busyShare(rate: number | null): { share: number | null; idle: boolean } {
  return rate === null ? { share: null, idle: false } : { share: rate, idle: rate < 0.05 };
}

/** More tiles than this in all and the tiles are compact. */
export const COMPACT_ABOVE = 16;

/** Tile grid of the worker block: columns and the height of one row of tiles, in px (theme.css matches). */
export const TILE_GRID = { regular: { cols: 4, pitch: 80 }, compact: { cols: 8, pitch: 32 } } as const;

/** Instances in address order: IPv4 hosts by their octets as numbers, then the port; others as text, after. */
export function compareInstances(a: string, b: string): number {
  const parse = (s: string) => {
    const m = /^(\d+)\.(\d+)\.(\d+)\.(\d+)(?::(\d+))?$/.exec(s);
    return m ? m.slice(1).map((x) => Number(x ?? 0)) : null;
  };
  const pa = parse(a), pb = parse(b);
  if (pa && pb) {
    for (let i = 0; i < pa.length; i++) if (pa[i] !== pb[i]) return pa[i]! - pb[i]!;
    return 0;
  }
  if (pa || pb) return pa ? -1 : 1;
  return a.localeCompare(b);
}

/** The batch-worker containers: the `instance`s of `batch.busy` (a 10 s rate, so a dead container
 *  drops out), in address order. Empty before any batch-worker has decided a group. */
export function batchInstances(v: PollResult): string[] {
  const seen = new Set<string>();
  for (const x of v["batch.busy"] ?? []) seen.add(x.labels.instance ?? "");
  return [...seen].sort(compareInstances);
}

/** Height of the tiles in px (at least one regular row). */
export function tilesHeight(tiles: number): number {
  const g = tiles > COMPACT_ABOVE ? TILE_GRID.compact : TILE_GRID.regular;
  return Math.max(TILE_GRID.regular.pitch, Math.ceil(tiles / g.cols) * g.pitch);
}

/**
 * One tile per batch-worker container: its instance, its busy share (group seconds per second,
 * summed over the container's workers: 100% is one worker in groups all the time, so 8 workers
 * reach 800%) with a meter capped at one worker, and the p99 group time of all containers.
 */
export function BatchTiles({ values }: { values: PollResult }) {
  const instances = batchInstances(values);
  if (instances.length === 0) return <div className="workers none">no batch-worker samples yet</div>;
  const busy = new Map<string, number>();
  for (const x of values["batch.busy"] ?? []) {
    const k = x.labels.instance ?? "";
    busy.set(k, (busy.get(k) ?? 0) + x.value);
  }
  const p99 = sum(values["batch.group_p99_s"]);
  const compact = instances.length > COMPACT_ABOVE;
  return (
    <ul className={compact ? "workers btiles compact" : "workers btiles"}>
      {instances.map((instance) => {
        const { share, idle } = busyShare(busy.get(instance) ?? null);
        const color = idle ? "var(--text-muted)" : "var(--text-cyan)";
        const pct = share === null ? 0 : Math.round(share * 100);
        const meter = share === null ? 0 : Math.min(1, share);
        const name = `batch-worker ${instance}`;
        return (
          <li key={instance} aria-label={name} title={instance} className={compact ? "wtile compact" : "wtile"} style={{ borderColor: color, color: "var(--text-main)" }}>
            <div className="inst" style={{ color, fontWeight: 700 }}>{instance}</div>
            <div>{pct}%{idle && !compact ? <> <span>idle</span></> : null}</div>
            {compact ? null : <div className="k">p99 {fmtMs(p99 === null ? null : p99 * 1000)}</div>}
            <div className="bar" style={{ color }}>
              <div role="meter" aria-label={`${name} busy share`} aria-valuemin={0} aria-valuemax={1} aria-valuenow={meter}
                aria-valuetext={idle ? `${pct}% idle` : `${pct}%`} style={{ width: `${Math.round(meter * 100)}%` }} />
            </div>
          </li>
        );
      })}
    </ul>
  );
}
