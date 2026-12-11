import { useState, type ReactNode } from "react";
import { useRun } from "../../store/run";
import { harness, type Harness } from "../../api/harness";
import { isEnded, type Criterion, type RunState } from "../../api/types";
import { RunReport } from "../picker/RunReport";
import { DependencyCharts } from "../stair/DependencyCharts";
import { StepTable } from "../stair/StepTable";
import { Diagram } from "./Diagram";
import { Findings } from "./Findings";
import { Kpis } from "./Kpis";
import { RecentChart } from "./RecentChart";
import { Stages } from "./Stages";
import { DbWaits } from "./DbWaits";

export const STATE_MARK: Record<RunState, { mark: string; color: string }> = {
  preparing: { mark: "◌", color: "var(--text-amber)" },
  running: { mark: "●", color: "var(--text-lime)" },
  draining: { mark: "◐", color: "var(--text-amber)" },
  verifying: { mark: "◐", color: "var(--text-amber)" },
  passed: { mark: "✓", color: "var(--text-lime)" },
  failed: { mark: "✗", color: "var(--text-magenta)" },
  stopped: { mark: "■", color: "var(--text-muted)" },
};

export const CRIT_MARK: Record<Criterion, { mark: string; color: string; text: string }> = {
  pending: { mark: "…", color: "var(--text-amber)", text: "pending" },
  passed: { mark: "✓", color: "var(--text-lime)", text: "passed" },
  failed: { mark: "✗", color: "var(--text-magenta)", text: "failed" },
  not_set: { mark: "·", color: "var(--text-muted)", text: "not set" },
};

/** The followed run's header: state, id, sim day, the three criteria live, and Stop while it is not ended. */
export function Header({ api = harness }: { api?: Pick<Harness, "stop"> }) {
  const [stopError, setStopError] = useState<string | null>(null);
  const status = useRun((s) => s.status);
  const runId = useRun((s) => s.runId);
  const day = useRun((s) => s.snapshots.at(-1)?.day);
  const error = useRun((s) => s.error);
  const follow = useRun((s) => s.follow);
  const m = status ? STATE_MARK[status.state] : { mark: "○", color: "var(--text-muted)" };
  return (
    <header className="header">
      <h1><span className="accent">hptp</span>-load <span className="sub">live run</span></h1>
      <span className="badge" style={{ color: m.color }}>{m.mark} {status ? status.state : "no run"}{status?.phase && !isEnded(status.state) ? ` · ${status.phase}` : ""}</span>
      <span className="mono-muted">{status?.run_id ?? runId ?? "no run"}</span>
      <span className="mono-muted">sim day {day ?? status?.day ?? "—"}</span>
      <span role="group" aria-label="criteria" className="criteria-inline">
        {(["correctness", "liveness", "performance"] as const).map((k) => {
          const c = status ? CRIT_MARK[status.criteria[k]] : null;
          return <span key={k} className="crit" style={{ color: c?.color ?? "var(--text-muted)" }}>{k} {c ? `${c.mark} ${c.text}` : "—"}</span>;
        })}
      </span>
      {runId !== null && status && !isEnded(status.state) && (
        <button type="button" className="stop-btn" onClick={() => { setStopError(null); api.stop(runId).catch((e) => setStopError(e instanceof Error ? e.message : String(e))); }}>■ STOP</button>
      )}
      {stopError && <span role="alert" style={{ color: "var(--text-magenta)" }}>stop: {stopError}</span>}
      {error !== null && runId !== null && (
        <span role="alert" style={{ color: "var(--text-magenta)" }}>
          stream lost: {error instanceof Error ? error.message : String(error)}{" "}
          <button type="button" className="pill" onClick={() => follow(runId)}>Reconnect</button>
        </span>
      )}
    </header>
  );
}

/** The run screen: header, the panel slot (the run picker), and the followed run: live (KPIs,
 *  diagram, chart, findings) while it is going, its report once it has ended. */
export function LiveRun({ panel, api }: { panel?: ReactNode; api?: Pick<Harness, "stop"> }) {
  const runId = useRun((s) => s.runId);
  const ended = useRun((s) => s.status !== null && isEnded(s.status.state));
  const stair = useRun((s) => s.snapshots.at(-1)?.staircase ?? null);
  if (runId !== null && ended) {
    return (
      <>
        <Header api={api} />
        <div className="live-body">
          <div className="panel-slot" data-slot="control-panel">{panel}</div>
          <main className="live-main"><RunReport id={runId} /></main>
        </div>
      </>
    );
  }
  return (
    <>
      <Header api={api} />
      <Kpis />
      <div className="live-body">
        <div className="panel-slot" data-slot="control-panel">{panel}</div>
        <main className="live-main">
          {stair && (
            <section className="card stair-card" aria-label="Staircase">
              <DependencyCharts runs={[{ id: runId ?? "live", label: "this run", color: "#00e5ff", stair, live: true }]} />
              <StepTable stair={stair} />
            </section>
          )}
          <Diagram />
          <div className="cards">
            <RecentChart />
            <Findings />
            <Stages />
            <DbWaits />
          </div>
        </main>
      </div>
    </>
  );
}
