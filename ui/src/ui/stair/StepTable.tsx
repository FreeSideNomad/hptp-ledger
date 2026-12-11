import type { Staircase } from "../../api/types";
import { kneeLabel } from "./knee";
import { DASH, fmt, fmtMs } from "../live/format";

const pct = (n: number | null) => (n === null ? DASH : `${(n * 100).toFixed(1)}%`);

/** The staircase's steps, one row each, the knee row highlighted, then the tail after the last step. */
export function StepTable({ stair }: { stair: Staircase }) {
  const knee = stair.knee?.step;
  return (
    <table className="step-table" aria-label="Steps">
      <thead>
        <tr><th>#</th><th>offered</th><th>decided</th><th>published</th><th>p50</th><th>p90</th><th>p99</th><th>rejected</th><th>errors</th><th>late order / driver</th><th>CPU µs</th><th>flags</th></tr>
      </thead>
      <tbody>
        {stair.steps.map((s) => {
          const flags = [s.index === knee ? `knee (${kneeLabel(stair.knee!)})` : "", s.order_bound ? "order-bound" : "", s.driver_lag ? "driver lag" : "",
            !s.complete ? "incomplete" : "", stair.current_step === s.index ? "under way" : ""].filter(Boolean).join(", ");
          const none = s.latency_ms.count === 0;
          return (
            <tr key={s.index} className={s.index === knee ? "knee" : undefined} aria-label={`step ${s.index + 1}`}>
              <td>{s.index + 1}</td><td>{fmt(s.offered_per_s)}</td><td>{fmt(s.decided_per_s_median)}</td><td>{fmt(s.published_per_s_median)}</td>
              <td>{none ? DASH : fmtMs(s.latency_ms.p50)}</td><td>{none ? DASH : fmtMs(s.latency_ms.p90)}</td><td>{none ? DASH : fmtMs(s.latency_ms.p99)}</td>
              <td>{fmt(s.rejected)}</td><td style={s.errors > 0 ? { color: "var(--text-magenta)" } : undefined}>{fmt(s.errors)}</td>
              <td>{pct(s.order_late_share)} / {pct(s.driver_late_share)}</td><td>{fmt(s.cpu_probe_p50_us)}</td><td>{flags}</td>
            </tr>
          );
        })}
        <tr className="tail" aria-label="tail">
          <td>tail</td><td colSpan={3}>{fmt(stair.tail.count)} commands after the last step</td>
          <td>{stair.tail.latency_ms.count ? fmtMs(stair.tail.latency_ms.p50) : DASH}</td><td>{stair.tail.latency_ms.count ? fmtMs(stair.tail.latency_ms.p90) : DASH}</td>
          <td>{stair.tail.latency_ms.count ? fmtMs(stair.tail.latency_ms.p99) : DASH}</td><td colSpan={5} />
        </tr>
      </tbody>
    </table>
  );
}
