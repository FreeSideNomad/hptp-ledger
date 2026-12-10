import { useEffect, useRef, useState, type ReactNode } from "react";
import { useStore } from "zustand";
import type { StoreApi } from "zustand";
import { HarnessError, harness, type Harness } from "../../api/harness";
import { MAX_WORKERS_TOTAL, isEnded, type Criterion, type Overrides, type Profile, type StackState } from "../../api/types";
import { runStore, type RunState } from "../../store/run";
import { fmt } from "../live/format";

export type ControlApi = Pick<Harness, "profiles" | "stack" | "resetStack" | "start" | "stop">;

export const WORKERS = [1, 2, 4, 8, 16];
/** Worker containers (plan 11), offered for the deployed stack only. */
export const WORKER_CONTAINERS = [1, 2, 4, 8];
/** A deployed run's worker containers when none is picked (control.rs `RUN_WORKER_CONTAINERS`:
 *  the profiling runs' 4 workers × 8 containers). */
export const DEFAULT_WORKER_CONTAINERS = 8;
export const ACCOUNTS: Array<[number, string]> = [[1000, "1k"], [10_000, "10k"], [100_000, "100k"], [1_000_000, "1M"]];
export const COMMANDS = [10, 20, 50];
export const CLOSED_C = [128, 256, 512, 1024];
export const OPEN_RATES: Array<[number, string]> = [[5000, "5k"], [10_000, "10k"], [20_000, "20k"], [40_000, "40k"]];
export const RESET_COMMAND = "docker compose -f deploy/stack/compose.yaml down -v && docker compose -f deploy/stack/compose.yaml up -d";

type ShapeSel = { kind: "closed"; value: number } | { kind: "open"; value: number } | null;
type Notice = { code: string; message: string; runId?: string } | null;

const CRIT_MARK: Record<Criterion, { mark: string; color: string; text: string }> = {
  pending: { mark: "…", color: "var(--text-amber)", text: "pending" },
  passed: { mark: "✓", color: "var(--text-lime)", text: "passed" },
  failed: { mark: "✗", color: "var(--text-magenta)", text: "failed" },
  not_set: { mark: "·", color: "var(--text-muted)", text: "not set" },
};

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
function KindPills({ value, onPick, disabled }: { value: "closed" | "open" | null; onPick: (k: "closed" | "open" | null) => void; disabled: boolean }) {
  return (
    <div role="group" aria-label="load shape" className="ctl-group">
      <div className="lbl">load shape <span className="hint">{value === null ? "profile" : ""}</span></div>
      <div className="pills">
        {(["closed", "open"] as const).map((k) => (
          <button key={k} type="button" className="pill" aria-pressed={value === k} disabled={disabled} onClick={() => onPick(value === k ? null : k)}>{k} loop</button>
        ))}
      </div>
    </div>
  );
}
const plain = (xs: number[]): Array<[number, string]> => xs.map((x) => [x, String(x)]);

/** Why the panel refuses a worker shape, or null. Only when both numbers are picked: with
 *  `workers` left to the stack's default the harness checks it (its `bad_override` is the authority). */
export function workersTotalError(workers: number | null, containers: number | null): string | null {
  if (workers === null || containers === null || workers * containers <= MAX_WORKERS_TOTAL) return null;
  return `workers ${workers} × worker containers ${containers} = ${workers * containers} is above ${MAX_WORKERS_TOTAL}`;
}

/** The run control panel: profile, override pills, Start/Stop, the three criteria and the stack. */
/** `idlePollMs`: how often GET /stack is asked, while no live run is followed, for a run started elsewhere. */
export function ControlPanel({ api = harness, store = runStore, pollMs = 1000, idlePollMs = 2000 }: { api?: ControlApi; store?: StoreApi<RunState>; pollMs?: number; idlePollMs?: number }) {
  const runId = useStore(store, (s) => s.runId);
  const status = useStore(store, (s) => s.status);
  const error = useStore(store, (s) => s.error);
  // no status yet: locked while the stream is alive, free again once it has failed
  const running = runId !== null && (status ? !isEnded(status.state) : error === null);

  const [profiles, setProfiles] = useState<Profile[]>([]);
  const [profile, setProfile] = useState<string | null>(null);
  const [workers, setWorkers] = useState<number | null>(null);
  const [containers, setContainers] = useState<number | null>(null);
  const [accounts, setAccounts] = useState<number | null>(null);
  const [cmds, setCmds] = useState<number | null>(null);
  const [shape, setShape] = useState<ShapeSel>(null);
  const [seed, setSeed] = useState("");
  const [stack, setStack] = useState<StackState | null>(null);
  const [noStackApi, setNoStackApi] = useState(false);
  const [stackError, setStackError] = useState<string | null>(null);
  const [notice, setNotice] = useState<Notice>(null);
  const [busy, setBusy] = useState(false);
  const alive = useRef(true);
  useEffect(() => { alive.current = true; return () => { alive.current = false; }; }, []);

  useEffect(() => {
    api.profiles().then((p) => { if (alive.current) { setProfiles(p); setProfile((c) => c ?? p[0]?.name ?? null); } })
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

  // A run started elsewhere (the CLI, another tab) shows here too: while no live run is followed,
  // GET /stack is polled, and its current_run is followed once it names a run not already followed.
  useEffect(() => {
    if (running) return;
    const t = setInterval(() => void refreshStack(), idlePollMs);
    return () => clearInterval(t);
  }, [api, running, idlePollMs]);
  useEffect(() => {
    const current = stack?.current_run;
    if (!running && current && current !== store.getState().runId) store.getState().follow(current);
  }, [stack, running, store]);

  const resetting = stack?.reset?.state === "running";
  useEffect(() => {
    if (!resetting) return;
    const t = setInterval(() => void refreshStack(), pollMs); // keeps going through failed polls
    return () => clearInterval(t);
  }, [resetting, pollMs, api]);

  const seedNum = seed.trim() === "" ? undefined : Number(seed);
  const seedBad = seed.trim() !== "" && !(/^\d+$/.test(seed.trim()) && Number.isSafeInteger(seedNum));
  const prof = profiles.find((p) => p.name === profile);
  // worker containers exist on the deployed stack only: not shown, and so never sent, otherwise
  const deployed = stack?.stack === "deployed";
  const pickedContainers = deployed ? containers : null;
  const totalBad = workersTotalError(workers, pickedContainers);

  const overrides = (): Overrides | undefined => {
    if (noStackApi) return undefined;
    const o: Overrides = {};
    if (workers !== null) o.workers = workers;
    if (pickedContainers !== null) o.worker_containers = pickedContainers;
    if (accounts !== null) o.accounts = accounts;
    if (cmds !== null) o.commands_per_day = cmds;
    if (shape) o.shape = shape.kind === "closed" ? { closed: { c: shape.value } } : { open: { rate: shape.value } };
    return Object.keys(o).length > 0 ? o : undefined;
  };

  const start = async () => {
    if (!profile || busy || totalBad) return;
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
  const stop = async () => {
    if (!runId) return;
    try { await api.stop(runId); } catch (e) { if (alive.current) setNotice({ code: "stop", message: errText(e) }); }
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
  const c = status?.criteria;
  const stackBox: ReactNode = noStackApi ? (
    <div className="stack-box">
      <div className="hint">stack state unknown (GET /stack is not served); reset it by hand:</div>
      <code className="cmd">{RESET_COMMAND}</code>
    </div>
  ) : stack ? (
    <div className="stack-box">
      <div>{stack.stack} stack · <span style={{ color: stack.fresh ? "var(--text-lime)" : "var(--text-amber)" }}>{stack.fresh ? "fresh" : "not fresh"}</span></div>
      {!stack.fresh && <ul className="reasons">{stack.reasons.map((r) => <li key={r}>{r}</li>)}</ul>}
      {stack.current_run && stack.current_run !== runId && (
        <div className="hint">run {stack.current_run} is going · <a href={`?run=${stack.current_run}`} onClick={(e) => { e.preventDefault(); store.getState().follow(stack.current_run!); }}>follow {stack.current_run}</a></div>
      )}
      {stack.reset && <div className="hint">reset {stack.reset.state}: {stack.reset.step}{stack.reset.detail ? ` (${stack.reset.detail})` : ""}</div>}
      {stack.stack === "deployed"
        ? <button type="button" className="reset-btn" disabled={running || resetting} onClick={reset}>Reset stack</button>
        : !stack.fresh && <code className="cmd">{RESET_COMMAND}</code>}
    </div>
  ) : stackError ? <div className="stack-box"><div className="hint">stack state unavailable: {stackError}</div></div> : <div className="hint">stack: …</div>;

  return (
    <aside className="control" aria-label="Run control">
      <h2>Run control</h2>
      <div className="hint">{lock ? "overrides are locked while a run is not ended" : "unset overrides use the profile's values"}</div>

      <div role="group" aria-label="profile" className="ctl-group">
        <div className="lbl">Profile</div>
        <div className="pills">
          {profiles.map((p) => (
            <button key={p.name} type="button" className="pill" aria-pressed={profile === p.name} disabled={lock} onClick={() => setProfile(p.name)}>{p.name}</button>
          ))}
        </div>
      </div>

      {noStackApi ? (
        <div className="stack-box">
          <div>accounts: {prof ? fmt(prof.accounts) : "—"} · workers, commands per day, shape: profile</div>
          <div className="hint">overrides need plan 10 ask 1</div>
        </div>
      ) : (
        <>
          <Pills label="workers" options={plain(WORKERS)} value={workers} onPick={setWorkers} disabled={lock} hint="profile" />
          {deployed && <Pills label="worker containers" options={plain(WORKER_CONTAINERS)} value={containers} onPick={setContainers} disabled={lock} hint={String(DEFAULT_WORKER_CONTAINERS)} />}
          {totalBad && <div className="hint" role="alert" style={{ color: "var(--text-magenta)" }}>{totalBad}</div>}
          <Pills label="accounts" options={ACCOUNTS} value={accounts} onPick={setAccounts} disabled={lock} hint={`profile: ${prof ? fmt(prof.accounts) : "—"}`} />
          <Pills label="commands per account per day" options={plain(COMMANDS)} value={cmds} onPick={setCmds} disabled={lock} hint="profile" />
          <KindPills value={shape?.kind ?? null} disabled={lock}
            onPick={(k) => setShape(k === null ? null : k === "closed" ? { kind: "closed", value: CLOSED_C[0]! } : { kind: "open", value: OPEN_RATES[0]![0] })} />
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
        {lock
          ? <button type="button" className="stop-btn" onClick={stop}>■ STOP</button>
          : <button type="button" className="start-btn" disabled={!profile || seedBad || busy || resetting || totalBad !== null} onClick={start}>▶ START RUN</button>}
      </div>

      {notice && (
        <div role="alert" className="notice">
          {notice.message}
          {notice.code === "run_active" && notice.runId && (
            <> · <a href={`?run=${notice.runId}`} onClick={(e) => { e.preventDefault(); store.getState().follow(notice.runId!); setNotice(null); }}>follow {notice.runId}</a></>
          )}
        </div>
      )}

      <div role="group" aria-label="criteria" className="ctl-group">
        <div className="lbl">Criteria</div>
        <div className="criteria">
          {(["correctness", "liveness", "performance"] as const).map((k) => {
            const m = c ? CRIT_MARK[c[k]] : null;
            return (
              <div key={k} className="crit" style={{ color: m?.color ?? "var(--text-muted)", borderColor: m?.color ?? "var(--line)" }}>
                <span>{k}</span> <span>{m ? `${m.mark} ${m.text}` : "—"}</span>
              </div>
            );
          })}
        </div>
      </div>

      <div className="ctl-group"><div className="lbl">Stack</div>{stackBox}</div>
    </aside>
  );
}

/** `run_active` names the run not ended (3c7bfe5): offer to follow it. */
const runActive = (e: HarnessError): Notice => ({ code: e.error, message: "a run is going", runId: e.runId });

function errText(e: unknown): string { return e instanceof Error ? e.message : String(e); }
