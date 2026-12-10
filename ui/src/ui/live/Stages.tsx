import type { PollResult, Sample } from "../../prom/queries";
import { useProm } from "../../store/prom";
import { DASH, fmtMs } from "./format";

// The Stages panel (profiling spec, "The UI"): for the api, each worker container and each
// consumer, a stacked bar of the last 30 s by stage, and the p99 of each. A bar stacks only a
// role's top-level stages, which do not contain one another; nested stages are listed beneath.

export interface Seg { stage: string; share: number; p99: number | null }
export interface StageBar { id: string; segments: Seg[]; nested: Seg[] }

/** The worker's outer stages: top level, and the worker's wall time together. */
export const WORKER_OUTER = ["read", "handle", "ack", "tsq_unread", "read_empty", "idle", "reconnect"] as const;
const GL = ["wait", "gather", "apply", "store", "commit", "write_days"];
const ARCHIVER = ["batch_open", "put", "commit"];
/** The batched read store's list (readstore spec), when `event` is not recorded. */
const READSTORE_BATCHED = ["wait", "gather", "load", "apply", "write", "repair", "store_offset"];
const RECON_NESTED = ["check", "audit", "checkpoint", "write", "day"];
const API_TOP = ["prepare", "execute", "send"];

type Stage = Map<string, number>;
/** stage -> value; `by` is the extra label (the worker's `instance`), "" when there is none. */
function grouped(s: Sample[] | null | undefined, by = ""): Map<string, Stage> {
  const m = new Map<string, Stage>();
  for (const x of s ?? []) {
    const stage = x.labels.stage;
    if (stage === undefined) continue;
    const g = by ? (x.labels[by] ?? "") : "";
    const st = m.get(g) ?? new Map<string, number>();
    st.set(stage, (st.get(stage) ?? 0) + x.value);
    m.set(g, st);
  }
  return m;
}
const one = (s: Sample[] | null | undefined): Stage => grouped(s).get("") ?? new Map();

const seg = (stage: string, share: number, p99: Stage): Seg => ({ stage, share, p99: p99.get(stage) ?? null });
const pick = (r: Stage, p99: Stage, stages: readonly string[], over = 1): Seg[] =>
  stages.filter((s) => r.has(s)).map((s) => seg(s, r.get(s)! / over, p99));
const rest = (name: string, whole: number, parts: Seg[], p99: Stage): Seg =>
  ({ stage: name, share: Math.max(0, whole - parts.reduce((a, s) => a + s.share, 0)), p99: p99.get(name) ?? null });

/** The bars of the panel from the poll's stage queries; a role with no stage samples has no bar. */
export function stageBars(v: PollResult): StageBar[] {
  const bars: StageBar[] = [];

  const api = one(v["stages.api"]), apiP = one(v["stages.api_p99"]);
  const request = api.get("request");
  if (request !== undefined && request > 0) {
    const top = pick(api, apiP, API_TOP, request);
    bars.push({ id: "api", segments: [...top, rest("rest of request", 1, top, new Map())], nested: [seg("request", 1, apiP)] });
  }

  const outer = grouped(v["stages.worker"], "instance"), outerP = grouped(v["stages.worker_p99"], "instance");
  const inner = grouped(v["stages.worker_inner"], "instance"), innerP = grouped(v["stages.worker_inner_p99"], "instance");
  const counts = new Map((v["stages.worker_count"] ?? []).map((x) => [x.labels.instance ?? "", x.value] as const));
  for (const [instance, r] of [...outer].sort(([a], [b]) => a.localeCompare(b))) {
    const workers = Math.max(1, counts.get(instance) ?? 1); // wall time is one second per worker per second
    const handle = r.get("handle") ?? 0;
    const nested = pick(inner.get(instance) ?? new Map(), innerP.get(instance) ?? new Map(), INNER_ORDER, handle > 0 ? handle : Infinity);
    bars.push({ id: `workers ${instance}`, segments: pick(r, outerP.get(instance) ?? new Map(), WORKER_OUTER, workers), nested });
  }

  const gl = one(v["stages.gl"]);
  if (gl.size) bars.push({ id: "GL", segments: pick(gl, one(v["stages.gl_p99"]), GL), nested: [] });

  const rs = one(v["stages.readstore"]), rsP = one(v["stages.readstore_p99"]);
  if (rs.has("event")) {
    const top = pick(rs, rsP, ["apply", "mongo"]);
    bars.push({ id: "read store", segments: [...top, rest("rest of event", rs.get("event")!, top, rsP)], nested: [seg("event", rs.get("event")!, rsP)] });
  } else if (rs.size) {
    bars.push({ id: "read store", segments: pick(rs, rsP, READSTORE_BATCHED), nested: [] });
  }

  const ar = one(v["stages.archiver"]);
  if (ar.size) bars.push({ id: "archiver", segments: pick(ar, one(v["stages.archiver_p99"]), ARCHIVER), nested: [] });

  const rc = one(v["stages.recon"]), rcP = one(v["stages.recon_p99"]);
  if (rc.size) {
    const top = pick(rc, rcP, ["handle", "settle"]);
    bars.push({
      id: "recon",
      segments: [...top, { stage: "between", share: Math.max(0, 1 - top.reduce((a, s) => a + s.share, 0)), p99: null }],
      nested: pick(rc, rcP, RECON_NESTED),
    });
    // ledger_read runs on the reader task, concurrently: the reader's busy share, a bar of its own
    if (rc.has("ledger_read")) {
      const busy = Math.min(1, rc.get("ledger_read")!);
      bars.push({ id: "recon reader", segments: [seg("ledger_read", busy, rcP), { stage: "idle", share: 1 - busy, p99: null }], nested: [] });
    }
  }
  return bars;
}

const INNER_ORDER = ["begin", "lock_command", "outcome_lookup", "lock_account", "clock", "history", "decide", "roll", "write", "commit"];

const PALETTE = ["#00e5ff", "#ff2fd0", "#a6ff00", "#ffc400", "#b388ff", "#ff6b3d", "#6fc8a2"];
const IDLE = "#2a2a55";
const pct = (n: number) => `${(n * 100).toFixed(n < 0.1 && n > 0 ? 1 : 0)}%`;
const p99Text = (p: number | null) => (p === null ? DASH : fmtMs(p * 1000));
const quiet = new Set(["idle", "between", "wait", "read_empty"]);

function Item({ s, i, name }: { s: Seg; i: number; name: string }) {
  return (
    <li aria-label={`${name} ${s.stage}`} className="stage-item">
      <span className="swatch" style={{ background: quiet.has(s.stage) ? IDLE : PALETTE[i % PALETTE.length] }} />
      <span>{s.stage}</span><span>{pct(s.share)}</span><span className="k">p99 {p99Text(s.p99)}</span>
    </li>
  );
}

/** The live Stages panel: one bar per role from the last 30 s of Prometheus. */
export function Stages() {
  const v = useProm((s) => s.values);
  const bars = stageBars(v);
  return (
    <section className="card stages" aria-label="Stages">
      <h2>Stages · last 30 s</h2>
      {bars.length === 0 ? <p role="status" className="mono-muted">metrics off: no stage samples yet</p> : bars.map((b) => (
        <div key={b.id} role="group" aria-label={`stages ${b.id}`} className="stage-role">
          <div className="stage-title">{b.id}</div>
          <div className="stagebar" aria-hidden="true">
            {b.segments.map((s, i) => (
              <span key={s.stage} data-stage={s.stage} style={{ width: `${Math.min(100, s.share * 100)}%`, background: quiet.has(s.stage) ? IDLE : PALETTE[i % PALETTE.length] }} />
            ))}
          </div>
          <ul aria-label="stacked">{b.segments.map((s, i) => <Item key={s.stage} s={s} i={i} name="stacked" />)}</ul>
          {b.nested.length > 0 && (
            <ul aria-label="nested" className="nested">{b.nested.map((s, i) => <Item key={s.stage} s={s} i={i} name="nested" />)}</ul>
          )}
        </div>
      ))}
    </section>
  );
}
