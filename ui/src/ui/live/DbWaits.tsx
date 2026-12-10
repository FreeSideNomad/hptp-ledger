import { useRun } from "../../store/run";
import type { DbWait } from "../../api/types";

// The DB waits panel (profiling spec, "The UI"): the wait sampler's last 30 s from the
// harness's Snapshot, by role and wait event. Outside a profiled window the sampler is off and
// the panel says so.

export interface WaitRow { label: string; share: number }
export interface RoleWaits { role: string; names: number; rows: WaitRow[] }

const stateOf = (w: DbWait): string => {
  const state = w.state ?? "no state";
  if (w.wait_event_type === null && w.wait_event === null) return state === "active" ? "active · on CPU" : state;
  return `${state} · ${w.wait_event_type ?? "?"}/${w.wait_event ?? "?"}`;
};

/** The role of an `application_name` (`api-<host>-<i>`, `worker-<host>-<n>`, `sweep`): its first word. */
const roleOf = (name: string): string => name.split("-")[0] || name;

/** Per role: each key's share, averaged over the role's names (each name's shares add up to 1). */
export function waitsByRole(waits: readonly DbWait[]): RoleWaits[] {
  const roles = new Map<string, { names: Set<string>; keys: Map<string, number> }>();
  for (const w of waits) {
    const r = roles.get(roleOf(w.name)) ?? { names: new Set(), keys: new Map() };
    r.names.add(w.name);
    const label = stateOf(w);
    r.keys.set(label, (r.keys.get(label) ?? 0) + w.share);
    roles.set(roleOf(w.name), r);
  }
  return [...roles].sort(([a], [b]) => a.localeCompare(b)).map(([role, r]) => ({
    role, names: r.names.size,
    rows: [...r.keys].map(([label, sum]) => ({ label, share: sum / r.names.size })).sort((a, b) => b.share - a.share),
  }));
}

const COLORS = ["#a6ff00", "#ffc400", "#ff2fd0", "#00e5ff", "#b388ff", "#ff6b3d"];

export function DbWaits() {
  const waits = useRun((s) => s.snapshots.at(-1)?.db_waits);
  const roles = waits && waits.length > 0 ? waitsByRole(waits) : [];
  return (
    <section className="card dbwaits" aria-label="DB waits">
      <h2>DB waits · last 30 s</h2>
      {roles.length === 0 ? (
        <p role="status" className="mono-muted">sampler off: it runs only inside a profiled window</p>
      ) : roles.map((r) => (
        <div key={r.role} role="group" aria-label={`db waits ${r.role}`} className="stage-role">
          <div className="stage-title">{r.role} <span className="k">({r.names} {r.names === 1 ? "backend" : "backends"})</span></div>
          <div className="stagebar" aria-hidden="true">
            {r.rows.map((x, i) => <span key={x.label} style={{ width: `${x.share * 100}%`, background: COLORS[i % COLORS.length] }} />)}
          </div>
          <ul>
            {r.rows.map((x, i) => (
              <li key={x.label} className="stage-item">
                <span className="swatch" style={{ background: COLORS[i % COLORS.length] }} />
                <span>{x.label}</span><span>{Math.round(x.share * 100)}%</span>
              </li>
            ))}
          </ul>
        </div>
      ))}
    </section>
  );
}
