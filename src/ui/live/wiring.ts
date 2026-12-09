import { harness } from "../../api/harness";
import { isEnded } from "../../api/types";
import { runStore } from "../../store/run";
import { startPoller } from "../../store/prom";

/** Outside React: the Prometheus poller while a run is going, and the followed run's status and
 *  findings every 2 s. Returns a stop function. */
export function startLiveWiring(): () => void {
  const active = () => { const s = runStore.getState(); return s.runId !== null && !(s.status && isEnded(s.status.state)); };
  const stopPoll = startPoller(
    () => { const t = Date.parse(runStore.getState().status?.started_at ?? ""); return Number.isFinite(t) ? t : undefined; },
    active,
  );
  let busy = false;
  const refresh = async () => {
    const id = runStore.getState().runId;
    if (!id || busy) return;
    busy = true;
    try {
      const [status, findings] = await Promise.all([harness.status(id), harness.findings(id)]);
      if (runStore.getState().runId === id) { runStore.getState().setStatus(status); runStore.getState().setFindings(findings); }
    } catch { /* the stream's own error state shows a broken connection */ }
    finally { busy = false; }
  };
  const timer = setInterval(refresh, 2000);
  void refresh();
  return () => { stopPoll(); clearInterval(timer); };
}
