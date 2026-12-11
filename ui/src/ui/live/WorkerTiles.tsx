import type { PollResult } from "../../prom/queries";
import { fmt, fmtMs, fmtRate, type Samples } from "./format";

export function busyShare(rate: number | null): { share: number | null; idle: boolean } {
  return rate === null ? { share: null, idle: false } : { share: rate, idle: rate < 0.05 };
}

/** The 10 s queries decide which workers exist; p99 (a 30 s window) lingers for dead containers, so it only decorates tiles. */
const WORKER_KEYS = ["workers.commands_per_s", "workers.busy"] as const;

/** One worker container: its Prometheus `instance` ("" when the samples carry none) and its `worker` labels. */
export interface WorkerGroup { instance: string; workers: string[] }

/** More (instance, worker) pairs than this in all and the tiles are compact. */
export const COMPACT_ABOVE = 16;

/** Tile grid of the worker block: columns and the height of one row of tiles, in px (theme.css matches). */
export const TILE_GRID = { regular: { cols: 4, pitch: 80 }, compact: { cols: 8, pitch: 32 } } as const;
/** Height of a container's heading, shown when there is more than one container. */
export const GROUP_HEAD = 16;

const pairKey = (instance: string, worker: string) => `${instance}\u0000${worker}`;

/** The one `instance` of the worker samples that carry one, if there is exactly one; else "".
 *  A sample without `instance` (a worker query recorded before plan 11) belongs to it. */
export function soleInstance(v: PollResult): string {
  const seen = new Set<string>();
  for (const k of WORKER_KEYS) for (const x of v[k] ?? []) if (x.labels.instance !== undefined) seen.add(x.labels.instance);
  return seen.size === 1 ? [...seen][0]! : "";
}

/** One number per (instance, worker): the `worker` label repeats in every worker container. */
export function byWorker(s: Samples, sole = ""): Map<string, number> {
  const m = new Map<string, number>();
  for (const x of s ?? []) {
    const w = x.labels.worker;
    if (w === undefined) continue;
    const k = pairKey(x.labels.instance ?? sole, w);
    m.set(k, (m.get(k) ?? 0) + x.value);
  }
  return m;
}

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

/** The worker containers found in the commands/s and busy queries (not p99, whose window outlives a container), in address order, each with its
 *  worker labels in numeric order. */
export function workerGroups(v: PollResult): WorkerGroup[] {
  const by = new Map<string, Set<string>>();
  const sole = soleInstance(v);
  for (const k of WORKER_KEYS)
    for (const x of v[k] ?? []) {
      const w = x.labels.worker;
      if (w === undefined) continue;
      const inst = x.labels.instance ?? sole;
      by.set(inst, (by.get(inst) ?? new Set()).add(w));
    }
  return [...by.keys()].sort(compareInstances).map((instance) => ({
    instance,
    workers: [...by.get(instance)!].sort((a, b) => Number(a) - Number(b) || a.localeCompare(b)),
  }));
}

/** Workers in all: the number of (instance, worker) pairs. */
export const workerCount = (groups: WorkerGroup[]): number => groups.reduce((a, g) => a + g.workers.length, 0);

/** Height of the worker tiles in px (at least one regular row): rows of tiles, plus a heading
 *  per container when there is more than one. */
export function tilesHeight(groups: WorkerGroup[]): number {
  if (groups.length === 0) return TILE_GRID.regular.pitch;
  const g = workerCount(groups) > COMPACT_ABOVE ? TILE_GRID.compact : TILE_GRID.regular;
  const rows = groups.reduce((a, x) => a + Math.ceil(x.workers.length / g.cols), 0);
  return Math.max(TILE_GRID.regular.pitch, rows * g.pitch + (groups.length > 1 ? groups.length * GROUP_HEAD : 0));
}

/** One tile per (instance, worker), grouped by container: commands/s, p99 handle time, a busy bar;
 *  compact (commands/s and the bar) above COMPACT_ABOVE workers in all. */
export function WorkerTiles({ values }: { values: PollResult }) {
  // the tile name carries its container when there are several: "worker N" repeats in each
  const sole = soleInstance(values);
  const rate = byWorker(values["workers.commands_per_s"], sole);
  const busy = byWorker(values["workers.busy"], sole);
  const p99 = byWorker(values["workers.p99_s"], sole);
  const groups = workerGroups(values);
  const compact = workerCount(groups) > COMPACT_ABOVE;
  const many = groups.length > 1;
  const grid = (g: WorkerGroup, n: number) => {
    const name = (id: string) => (many ? `container ${n} worker ${id}` : `worker ${id}`);
    return (
    <div className={compact ? "workers compact" : "workers"}>
      {g.workers.map((id) => {
        const k = pairKey(g.instance, id);
        const { share, idle } = busyShare(busy.get(k) ?? null);
        const color = idle ? "var(--text-muted)" : "var(--text-cyan)";
        const p = p99.get(k);
        const r = rate.get(k) ?? null;
        const pct = share === null ? 0 : Math.round(Math.min(1, share) * 100);
        return (
          <div key={id} role="group" aria-label={name(id)} className={compact ? "wtile compact" : "wtile"} style={{ borderColor: color, color: "var(--text-main)" }}>
            <div style={{ color, fontWeight: 700 }}>W{id}{idle && !compact ? <> <span>idle</span></> : null}</div>
            {/* compact: the number alone (the block's sub line says commands/s); idle shows by colour and in the meter */}
            <div>{compact ? fmt(r) : fmtRate(r)}</div>
            {compact ? null : <div className="k">p99 {fmtMs(p === undefined ? null : p * 1000)}</div>}
            {share === null ? null : (
              <div className="bar" style={{ color }}>
                <div role="meter" aria-label={`${name(id)} busy share`} aria-valuemin={0} aria-valuemax={1} aria-valuenow={Math.min(1, share)}
                  aria-valuetext={idle ? `${pct}% idle` : `${pct}%`} style={{ width: `${pct}%` }} />
              </div>
            )}
          </div>
        );
      })}
    </div>
    );
  };
  // no worker series at all: a mechanism that runs none (sync-posting A decides in the api)
  if (groups.length === 0) return <div className="workers none">no workers on this mechanism</div>;
  if (groups.length === 1) return grid(groups[0]!, 1);
  return (
    <div className="wgroups">
      {groups.map((g, i) => (
        <div key={g.instance} role="group" aria-label={`container ${i + 1}`} title={g.instance} className="wgroup">
          <div className="wgroup-h" aria-hidden="true">container {i + 1}</div>
          {grid(g, i + 1)}
        </div>
      ))}
    </div>
  );
}
