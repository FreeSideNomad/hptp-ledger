import type { PollResult } from "../../prom/queries";
import { fmtMs } from "./format";

/** A container's batch workers when it reports none (`BATCH_WORKERS`'s default, service `BatchConfig`). */
export const DEFAULT_BATCH_WORKERS = 8;

/** A container's busy share: its group seconds per second (`busy`, workers in groups) over its
 *  `workers`; idle below 0.05 of each worker. */
export function busyShare(busy: number | null, workers: number): { share: number | null; idle: boolean } {
  if (busy === null) return { share: null, idle: false };
  const share = busy / Math.max(1, workers);
  return { share, idle: share < 0.05 };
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

/** Each instance's value of `key`; a sample with no `instance` label (an older query) counts for every instance. */
function perInstance(values: PollResult, key: string): { of: (instance: string) => number | null } {
  const by = new Map<string, number>();
  let any: number | null = null;
  for (const x of values[key] ?? []) {
    const k = x.labels.instance;
    if (k === undefined) any = (any ?? 0) + x.value;
    else by.set(k, (by.get(k) ?? 0) + x.value);
  }
  return { of: (instance) => by.get(instance) ?? any };
}

/**
 * One tile per batch-worker container: its instance, its busy share of its own workers (group
 * seconds per second over `hptp_batch_workers`, else [`DEFAULT_BATCH_WORKERS`]) with a meter, the
 * workers busy ("5.6 of 8"), and its own p99 group time.
 */
export function BatchTiles({ values }: { values: PollResult }) {
  const instances = batchInstances(values);
  if (instances.length === 0) return <div className="workers none">no batch-worker samples yet</div>;
  const busy = perInstance(values, "batch.busy");
  const workersOf = perInstance(values, "batch.workers");
  const p99Of = perInstance(values, "batch.group_p99_s");
  const compact = instances.length > COMPACT_ABOVE;
  return (
    <ul className={compact ? "workers btiles compact" : "workers btiles"}>
      {instances.map((instance) => {
        const reported = workersOf.of(instance);
        const workers = reported !== null && reported > 0 ? reported : DEFAULT_BATCH_WORKERS;
        const b = busy.of(instance);
        const { share, idle } = busyShare(b, workers);
        const color = idle ? "var(--text-muted)" : "var(--text-cyan)";
        const pct = share === null ? 0 : Math.round(share * 100);
        const meter = share === null ? 0 : Math.min(1, share);
        const of = `${b === null ? "—" : b.toFixed(1)} of ${workers}`;
        const p99 = p99Of.of(instance);
        const name = `batch-worker ${instance}`;
        const assumed = reported === null || reported <= 0 ? " (assumed: no worker count reported)" : "";
        return (
          <li key={instance} aria-label={name} title={`${instance}: ${of} workers busy${assumed}`} className={compact ? "wtile compact" : "wtile"} style={{ borderColor: color, color: "var(--text-main)" }}>
            <div className="inst" style={{ color, fontWeight: 700 }}>{instance}</div>
            <div>{pct}%{idle && !compact ? <> <span>idle</span></> : null}</div>
            {compact ? null : <div className="num">{of} busy</div>}
            {compact ? null : <div className="k">p99 {fmtMs(p99 === null ? null : p99 * 1000)}</div>}
            <div className="bar" style={{ color }}>
              <div role="meter" aria-label={`${name} busy share`} aria-valuemin={0} aria-valuemax={1} aria-valuenow={meter}
                aria-valuetext={`${pct}% of ${workers} workers${idle ? ", idle" : ""}`} style={{ width: `${Math.round(meter * 100)}%` }} />
            </div>
          </li>
        );
      })}
    </ul>
  );
}
