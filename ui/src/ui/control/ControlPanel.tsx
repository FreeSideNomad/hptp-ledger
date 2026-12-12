import { useEffect, useRef, useState, type ReactNode } from "react";
import { useStore } from "zustand";
import type { StoreApi } from "zustand";
import { HarnessError, harness, type Harness } from "../../api/harness";
import { MAX_WORKERS_TOTAL, isEnded, stairOf, type Overrides, type Profile, type StackState, type StairPlan } from "../../api/types";
import { runStore, type RunState } from "../../store/run";
import { fmt } from "../live/format";
import { DEFAULT_PLAN, historyCommands, historyErrors, planErrors, summary } from "../../stair/plan";

export type ControlApi = Pick<Harness, "profiles" | "stack" | "resetStack" | "start">;

export const WORKERS = [1, 2, 4, 8, 16];
/** Batch-worker containers (plan 11), offered for the deployed stack only. */
export const WORKER_CONTAINERS = [1, 2, 4, 8];
/** A deployed run's batch-worker containers when none is picked (control.rs `RUN_WORKER_CONTAINERS`:
 *  8 batch workers × 1 container). */
export const DEFAULT_WORKER_CONTAINERS = 1;
/** Each batch worker's group (`BATCH_GROUP`, 1–50), offered for the deployed stack only. */
export const BATCH_GROUPS = [1, 5, 10, 20, 50];
/** A run's group when none is picked (control.rs `BATCH_GROUP`). */
export const DEFAULT_BATCH_GROUP = 10;
export const ACCOUNTS: Array<[number, string]> = [[1000, "1k"], [10_000, "10k"], [100_000, "100k"], [1_000_000, "1M"]];
export const COMMANDS = [10, 20, 50];
export const CLOSED_C = [128, 256, 512, 1024];
export const OPEN_RATES: Array<[number, string]> = [[5000, "5k"], [10_000, "10k"], [20_000, "20k"], [40_000, "40k"]];
/** History commands per account before the stair day (plan 13). */
export const HISTORY = [0, 10, 50, 200];
export const RESET_COMMAND = "docker compose -f deploy/stack/compose.yaml down -v && docker compose -f deploy/stack/compose.yaml up -d";

type ShapeSel = { kind: "staircase"; plan: StairPlan } | { kind: "closed"; value: number } | { kind: "open"; value: number } | null;
type Kind = "staircase" | "closed" | "open";
type Notice = { code: string; message: string; runId?: string } | null;

function Pills<T extends number>({ label, options, value, onPick, disabled, hint }: {
  label: string; options: Array<[T, string]>; value: T | null; onPick: (v: T | null) => void; disabled: boolean; hint: string;
}) {
  return (
    <div role="group" aria-label={label} className="ctl-group">
      <div className="lbl">{label} <span className="hint">{value === null ? hint : ""}</span></div>
      <div className="pills">
        {options.map(([v, text]) => (
          <button key={v} type="button" className="pill" aria-pressed={value === v} disabled={disabled} onClick={() => onPick(value === v ? null : v)}>{text}</button>
        ))}
      </div>
    </div>
  );
}
function KindPills({ value, onPick, disabled, noStair }: { value: Kind | null; onPick: (k: Kind | null) => void; disabled: boolean; noStair: string | null }) {
  return (
    <div role="group" aria-label="load shape" className="ctl-group">
      <div className="lbl">load shape <span className="hint">{value === null ? "profile" : ""}</span></div>
      <div className="pills">
        {(["staircase", "closed", "open"] as const).map((k) => (
          <button key={k} type="button" className="pill" aria-pressed={value === k} disabled={disabled || (k === "staircase" && noStair !== null)}
            title={k === "staircase" ? noStair ?? undefined : undefined} onClick={() => onPick(value === k ? null : k)}>{k === "staircase" ? "staircase load" : `${k} loop`}</button>
        ))}
      </div>
      {noStair && <div className="hint">staircase: {noStair}</div>}
    </div>
  );
}
const STAIR_FIELDS: Array<[keyof StairPlan, string]> = [["start", "start TPS"], ["step", "step TPS"], ["steps", "steps"], ["step_secs", "step secs"], ["warmup_secs", "warm-up secs"]];
/** The staircase's numbers: an empty or unreadable field is NaN, which `planErrors` refuses. */
function StairInputs({ plan, onChange, disabled, errors }: { plan: StairPlan; onChange: (p: StairPlan) => void; disabled: boolean; errors: string[] }) {
  return (
    <div role="group" aria-label="staircase" className="ctl-group">
      <div className="lbl">staircase</div>
      <div className="stair-fields">
        {STAIR_FIELDS.map(([k, label]) => (
          <label key={k} className="stair-field"><span className="hint">{label}</span>
            <input aria-label={label} className="seed" inputMode="numeric" disabled={disabled} value={Number.isNaN(plan[k]) ? "" : String(plan[k])}
              onChange={(e) => onChange({ ...plan, [k]: e.target.value.trim() === "" ? NaN : Number(e.target.value) })} />
          </label>
        ))}
      </div>
      {errors.length === 0
        ? <div className="hint" aria-label="staircase summary">{summary(plan)}</div>
        : errors.map((e) => <div key={e} className="hint" role="alert" style={{ color: "var(--text-magenta)" }}>{e}</div>)}
    </div>
  );
}
/** Profiles with a staircase load first, `staircase` itself at their head (the form's default),
 *  in the harness's order otherwise (`mixed` sorts before `staircase` there). */
const stairFirst = (ps: Profile[]): Profile[] => {
  const stair = ps.filter((p) => stairOf(p.load));
  return [
    ...stair.filter((p) => p.name === "staircase"),
    ...stair.filter((p) => p.name !== "staircase"),
    ...ps.filter((p) => !stairOf(p.load)),
  ];
};
const plain = (xs: number[]): Array<[number, string]> => xs.map((x) => [x, String(x)]);

/** Why the panel refuses a worker shape, or null. Only when both numbers are picked: with
 *  `workers` left to the stack's default the harness checks it (its `bad_override` is the authority). */
export function workersTotalError(workers: number | null, containers: number | null): string | null {
  if (workers === null || containers === null || workers * containers <= MAX_WORKERS_TOTAL) return null;
  return `batch workers ${workers} × batch-worker containers ${containers} = ${workers * containers} is above ${MAX_WORKERS_TOTAL}`;
}

/** The start form (plan 13): profile, load shape (a staircase by default), override pills, Start, and the stack.
 *  Stop and the criteria are the followed run's, in its header; following a run is the run picker's. */
export function StartForm({ api = harness, store = runStore, pollMs = 1000 }: { api?: ControlApi; store?: StoreApi<RunState>; pollMs?: number }) {
  const runId = useStore(store, (s) => s.runId);
  const status = useStore(store, (s) => s.status);
  const error = useStore(store, (s) => s.error);
  // no status yet: locked while the stream is alive, free again once it has failed
  const running = runId !== null && (status ? !isEnded(status.state) : error === null);

  const [profiles, setProfiles] = useState<Profile[]>([]);
  const [profile, setProfile] = useState<string | null>(null);
  const [workers, setWorkers] = useState<number | null>(null);
  const [containers, setContainers] = useState<number | null>(null);
  const [group, setGroup] = useState<number | null>(null);
  const [accounts, setAccounts] = useState<number | null>(null);
  const [cmds, setCmds] = useState<number | null>(null);
  const [shape, setShape] = useState<ShapeSel>(null);
  const [history, setHistory] = useState<number | null>(null);
  const [seed, setSeed] = useState("");
  const [stack, setStack] = useState<StackState | null>(null);
  const [noStackApi, setNoStackApi] = useState(false);
  const [stackError, setStackError] = useState<string | null>(null);
  const [notice, setNotice] = useState<Notice>(null);
  const [busy, setBusy] = useState(false);
  const alive = useRef(true);
  useEffect(() => { alive.current = true; return () => { alive.current = false; }; }, []);
  /** A profile's own shape: a staircase profile starts on its plan; the others on the profile's shape. */
  const pickDefaults = (p: Profile) => {
    const plan = stairOf(p.load);
    setShape(plan && p.faults === "none" ? { kind: "staircase", plan } : null);
    setHistory(null);
  };

  useEffect(() => {
    api.profiles().then((p) => {
      if (!alive.current) return;
      const ps = stairFirst(p);
      setProfiles(ps);
      setProfile((c) => { if (c === null && ps[0]) { pickDefaults(ps[0]); return ps[0].name; } return c; });
    })
      .catch((e) => { if (alive.current) setNotice({ code: "profiles", message: errText(e) }); });
  }, [api]);

  const refreshStack = async (): Promise<StackState | null> => {
    try {
      const s = await api.stack();
      if (alive.current) { setStack(s); setNoStackApi(false); setStackError(null); }
      return s;
    } catch (e) {
      if (!alive.current) return null;
      if (e instanceof HarnessError && e.status === 404) { setNoStackApi(true); setStack(null); setStackError(null); }
      else setStackError(errText(e));
      return null;
    }
  };
  useEffect(() => { void refreshStack(); }, [api, running]);

  const resetting = stack?.reset?.state === "running";
  useEffect(() => {
    if (!resetting) return;
    const t = setInterval(() => void refreshStack(), pollMs); // keeps going through failed polls
    return () => clearInterval(t);
  }, [resetting, pollMs, api]);

  const seedNum = seed.trim() === "" ? undefined : Number(seed);
  const seedBad = seed.trim() !== "" && !(/^\d+$/.test(seed.trim()) && Number.isSafeInteger(seedNum));
  const prof = profiles.find((p) => p.name === profile);
  const noStair = !prof ? "no profile" : prof.faults === undefined ? "the harness does not offer it" : prof.faults !== "none" ? "the profile injects faults" : null;
  const stair = shape?.kind === "staircase" ? shape.plan : null;
  const accountsNow = accounts ?? prof?.accounts ?? 0;
  const historyDays = prof?.history_days ?? 0;
  // no pill picked: the harness keeps the profile's commands per day on each history day
  const profileHistory = (prof?.commands_per_day ?? 0) * historyDays;
  const historyNow = history ?? profileHistory;
  const stairBad = stair ? [...planErrors(stair, accountsNow || undefined), ...historyErrors(accountsNow, historyNow, historyDays)] : [];
  // worker containers exist on the deployed stack only: not shown, and so never sent, otherwise
  const deployed = stack?.stack === "deployed";
  const pickedContainers = deployed ? containers : null;
  const pickedGroup = deployed ? group : null;
  const totalBad = workersTotalError(workers, pickedContainers);

  const overrides = (): Overrides | undefined => {
    if (noStackApi) return undefined;
    const o: Overrides = {};
    if (workers !== null) o.workers = workers;
    if (pickedContainers !== null) o.worker_containers = pickedContainers;
    if (pickedGroup !== null) o.batch_group = pickedGroup;
    if (accounts !== null) o.accounts = accounts;
    if (cmds !== null && !stair) o.commands_per_day = cmds;
    if (shape) o.shape = shape.kind === "staircase" ? { staircase: shape.plan } : shape.kind === "closed" ? { closed: { c: shape.value } } : { open: { rate: shape.value } };
    if (stair && history !== null) o.history_per_account = history;
    return Object.keys(o).length > 0 ? o : undefined;
  };

  const start = async () => {
    if (!profile || busy || totalBad || stairBad.length > 0) return;
    setBusy(true); setNotice(null);
    try {
      const id = await api.start(profile, seedNum, overrides());
      store.getState().follow(id);
    } catch (e) {
      if (e instanceof HarnessError && e.error === "run_active") {
        if (alive.current) setNotice(runActive(e));
      } else if (e instanceof HarnessError && e.error === "reset_active") {
        // the reset's progress shows in the stack box, and Start stays disabled until it ends
        if (alive.current) setNotice({ code: e.error, message: `${e.message}; Start again once it is done` });
        void refreshStack();
      } else if (alive.current) {
        setNotice({ code: e instanceof HarnessError ? e.error : "error", message: errText(e) });
        if (e instanceof HarnessError && e.error === "stack_not_fresh") void refreshStack();
      }
    } finally { if (alive.current) setBusy(false); }
  };
  const reset = async () => {
    setNotice(null);
    try {
      await api.resetStack();
      const s = await refreshStack();
      // the reset was accepted but GET /stack does not show it yet: look once more so polling starts
      if (s && s.reset == null) setTimeout(() => { if (alive.current) void refreshStack(); }, 1000);
    }
    catch (e) {
      if (alive.current) setNotice(e instanceof HarnessError && e.error === "run_active" ? runActive(e) : { code: "reset", message: errText(e) });
    }
  };

  const lock = running;
  const stackBox: ReactNode = noStackApi ? (
    <div className="stack-box">
      <div className="hint">stack state unknown (GET /stack is not served); reset it by hand:</div>
      <code className="cmd">{RESET_COMMAND}</code>
    </div>
  ) : stack ? (
    <div className="stack-box">
      <div>{stack.stack} stack · <span style={{ color: stack.fresh ? "var(--text-lime)" : "var(--text-amber)" }}>{stack.fresh ? "fresh" : "not fresh"}</span></div>
      {!stack.fresh && <ul className="reasons">{stack.reasons.map((r) => <li key={r}>{r}</li>)}</ul>}
      {stack.reset && <div className="hint">reset {stack.reset.state}: {stack.reset.step}{stack.reset.detail ? ` (${stack.reset.detail})` : ""}</div>}
      {stack.stack === "deployed"
        ? <button type="button" className="reset-btn" disabled={running || resetting} onClick={reset}>Reset stack</button>
        : !stack.fresh && <code className="cmd">{RESET_COMMAND}</code>}
    </div>
  ) : stackError ? <div className="stack-box"><div className="hint">stack state unavailable: {stackError}</div></div> : <div className="hint">stack: …</div>;

  return (
    <section className="control start-form" aria-label="New run">
      <div className="hint">{lock ? "a run is going: stop it from its header to start another" : "unset overrides use the profile's values"}</div>

      <div role="group" aria-label="profile" className="ctl-group">
        <div className="lbl">Profile</div>
        <div className="pills">
          {profiles.map((p) => (
            <button key={p.name} type="button" className="pill" aria-pressed={profile === p.name} disabled={lock} onClick={() => { setProfile(p.name); pickDefaults(p); }}>{p.name}</button>
          ))}
        </div>
      </div>

      {noStackApi ? (
        <div className="stack-box">
          <div>accounts: {prof ? fmt(prof.accounts) : "—"} · batch workers, commands per day, shape: profile</div>
          <div className="hint">overrides need plan 10 ask 1</div>
        </div>
      ) : (
        <>
          <Pills label="batch workers" options={plain(WORKERS)} value={workers} onPick={setWorkers} disabled={lock} hint="profile" />
          {deployed && <Pills label="batch-worker containers" options={plain(WORKER_CONTAINERS)} value={containers} onPick={setContainers} disabled={lock} hint={String(DEFAULT_WORKER_CONTAINERS)} />}
          {deployed && <Pills label="batch group" options={plain(BATCH_GROUPS)} value={group} onPick={setGroup} disabled={lock} hint={String(DEFAULT_BATCH_GROUP)} />}
          {totalBad && <div className="hint" role="alert" style={{ color: "var(--text-magenta)" }}>{totalBad}</div>}
          <Pills label="accounts" options={ACCOUNTS} value={accounts} onPick={setAccounts} disabled={lock} hint={`profile: ${prof ? fmt(prof.accounts) : "—"}`} />
          <KindPills value={shape?.kind ?? null} disabled={lock} noStair={noStair}
            onPick={(k) => setShape(k === null ? null : k === "staircase" ? { kind: "staircase", plan: (prof && stairOf(prof.load)) ?? DEFAULT_PLAN }
              : k === "closed" ? { kind: "closed", value: CLOSED_C[0]! } : { kind: "open", value: OPEN_RATES[0]![0] })} />
          {stair && <StairInputs plan={stair} disabled={lock} errors={planErrors(stair, accountsNow || undefined)} onChange={(plan) => setShape({ kind: "staircase", plan })} />}
          {stair && (
            <>
              <Pills label="history commands per account" options={plain(HISTORY)} value={history} onPick={setHistory} disabled={lock || historyDays === 0} hint={historyDays === 0 ? "no history day" : `profile: ${fmt(profileHistory)}`} />
              {historyDays > 0 && <div className="hint" aria-label="planned history">{fmt(historyCommands(accountsNow, historyNow, historyDays))} history commands over {historyDays} day{historyDays === 1 ? "" : "s"}</div>}
              {historyErrors(accountsNow, historyNow, historyDays).map((e) => <div key={e} className="hint" role="alert" style={{ color: "var(--text-magenta)" }}>{e}</div>)}
            </>
          )}
          {!stair && <Pills label="commands per account per day" options={plain(COMMANDS)} value={cmds} onPick={setCmds} disabled={lock} hint="profile" />}
          {shape?.kind === "closed" && <Pills label="C" options={plain(CLOSED_C)} value={shape.value} onPick={(v) => v !== null && setShape({ kind: "closed", value: v })} disabled={lock} hint="" />}
          {shape?.kind === "open" && <Pills label="rate" options={OPEN_RATES} value={shape.value} onPick={(v) => v !== null && setShape({ kind: "open", value: v })} disabled={lock} hint="" />}
        </>
      )}

      <div className="ctl-group">
        <label className="lbl" htmlFor="ctl-seed">seed <span className="hint">optional</span></label>
        <div className="hint">whole number 0 to 9007199254740991; larger u64 seeds are not supported from the UI</div>
        <input id="ctl-seed" aria-label="seed" className="seed" inputMode="numeric" value={seed} disabled={lock} onChange={(e) => setSeed(e.target.value)} aria-invalid={seedBad} />
        {seedBad && <div className="hint" role="alert" style={{ color: "var(--text-magenta)" }}>seed must be a whole number from 0 to 9007199254740991</div>}
      </div>

      <div className="actions">
        <button type="button" className="start-btn" disabled={lock || !profile || seedBad || busy || resetting || totalBad !== null || stairBad.length > 0} onClick={start}>▶ START RUN</button>
      </div>

      {notice && (
        <div role="alert" className="notice">
          {notice.message}
          {notice.code === "run_active" && notice.runId && (
            <> · <a href={`?run=${notice.runId}`} onClick={(e) => { e.preventDefault(); store.getState().follow(notice.runId!); setNotice(null); }}>follow {notice.runId}</a></>
          )}
        </div>
      )}

      <div className="ctl-group"><div className="lbl">Stack</div>{stackBox}</div>
    </section>
  );
}

/** `run_active` names the run not ended (3c7bfe5): offer to follow it. */
const runActive = (e: HarnessError): Notice => ({ code: e.error, message: "a run is going", runId: e.runId });

function errText(e: unknown): string { return e instanceof Error ? e.message : String(e); }
