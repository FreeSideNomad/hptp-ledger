import { useRun } from "../../store/run";

/** Expected and unexpected counts, and the unexpected findings listed. */
export function Findings() {
  const findings = useRun((s) => s.findings);
  const snap = useRun((s) => s.snapshots.at(-1));
  const unexpected = findings.filter((f) => !f.expected);
  const expectedN = findings.length > 0 ? findings.length - unexpected.length : snap?.findings.expected ?? 0;
  const unexpectedN = findings.length > 0 ? unexpected.length : snap?.findings.unexpected ?? 0;
  return (
    <section className="card findings-card" aria-label="Findings">
      <div className="cap"><span>findings</span>
        <span>
          <span>expected {expectedN}</span>{" · "}
          <span style={{ color: unexpectedN > 0 ? "var(--text-magenta)" : "var(--text-lime)" }}>unexpected {unexpectedN}</span>
          {unexpectedN > 0 ? " ✗" : " ✓"}
        </span>
      </div>
      {unexpected.length === 0
        ? <div className="mono-muted">no unexpected findings</div>
        : <ul style={{ margin: 0, padding: 0, listStyle: "none" }}>
            {unexpected.map((f, i) => (
              <li key={i} style={{ color: "var(--text-magenta)", lineHeight: 1.6 }}>
                {f.check}{f.transit !== undefined ? ` transit ${f.transit}` : ""}{f.day ? ` ${f.day}` : ""}{f.account !== undefined ? ` account ${f.account}` : ""}: {f.detail}
              </li>
            ))}
          </ul>}
    </section>
  );
}
