import type { ReactNode } from "react";
import { useRun } from "../../store/run";
import { isEnded, type RunState } from "../../api/types";
import { Diagram } from "./Diagram";
import { Findings } from "./Findings";
import { Kpis } from "./Kpis";
import { RecentChart } from "./RecentChart";
import { Stages } from "./Stages";
import { DbWaits } from "./DbWaits";

const STATE_MARK: Record<RunState, { mark: string; color: string }> = {
  preparing: { mark: "◌", color: "var(--text-amber)" },
  running: { mark: "●", color: "var(--text-lime)" },
  draining: { mark: "◐", color: "var(--text-amber)" },
  verifying: { mark: "◐", color: "var(--text-amber)" },
  passed: { mark: "✓", color: "var(--text-lime)" },
  failed: { mark: "✗", color: "var(--text-magenta)" },
  stopped: { mark: "■", color: "var(--text-muted)" },
};

export function Header() {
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
      {error !== null && runId !== null && (
        <span role="alert" style={{ color: "var(--text-magenta)" }}>
          stream lost: {error instanceof Error ? error.message : String(error)}{" "}
          <button type="button" className="pill" onClick={() => follow(runId)}>Reconnect</button>
        </span>
      )}
    </header>
  );
}

/** The live screen: header, KPI strip, the panel slot (run control, Task 6), diagram, chart, findings. */
export function LiveRun({ panel }: { panel?: ReactNode }) {
  return (
    <>
      <Header />
      <Kpis />
      <div className="live-body">
        <div className="panel-slot" data-slot="control-panel">{panel}</div>
        <main className="live-main">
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
