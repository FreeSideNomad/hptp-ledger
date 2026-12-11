import { useEffect, useState } from "react";
import type { AccountPage, Ledger } from "../../api/ledger";
import { useAccounts } from "../../store/accounts";

export const PAGE = 20;

/** The accounts, a page at a time by keyset (spec D5): filters, Prev and Next, how far the
 *  search has reached and the table's estimated size. A row opens the account. */
export function AccountList({ ledger, open }: { ledger: Ledger; open: (id: number) => void }) {
  const { filters, cursors, setFilters, next, prev } = useAccounts();
  const [page, setPage] = useState<AccountPage | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [versions, setVersions] = useState<number[]>([]);
  const [jump, setJump] = useState(filters.from === undefined ? "" : String(filters.from));
  const after = cursors.at(-1);

  useEffect(() => {
    ledger.product().then((p) => {
      const compat = Array.isArray(p.product.compatible_versions) ? (p.product.compatible_versions as number[]) : [];
      setVersions([p.product.version, ...compat.filter((v) => v !== p.product.version)]);
    }, () => setVersions([]));
  }, [ledger]);

  useEffect(() => {
    let live = true;
    setErr(null);
    ledger.accounts({
      after, from: after === undefined ? filters.from : undefined, version: filters.version, status: filters.status, limit: PAGE,
    }).then((p) => { if (live) setPage(p); }, (e: Error) => { if (live) { setPage(null); setErr(e.message); } });
    return () => { live = false; };
  }, [ledger, after, filters]);

  const go = (e: React.FormEvent) => {
    e.preventDefault();
    const n = jump.trim() === "" ? undefined : Number(jump);
    setFilters({ ...filters, from: n !== undefined && Number.isFinite(n) ? n : undefined });
  };

  return (
    <div className="acc">
      <div className="header"><h1><span className="accent">Accounts</span></h1>
        {page?.estimate != null && <span className="mono-muted">about {page.estimate.toLocaleString()} accounts</span>}
      </div>
      <form className="acc-filters" onSubmit={go} aria-label="Filters">
        <label>From number <input inputMode="numeric" value={jump} onChange={(e) => setJump(e.target.value)} placeholder="1" aria-label="From number" /></label>
        <button type="submit">Go</button>
        <label>Type <select aria-label="Type" value={filters.version ?? ""} onChange={(e) => setFilters({ ...filters, version: e.target.value === "" ? undefined : Number(e.target.value) })}>
          <option value="">any</option>
          {versions.map((v) => <option key={v} value={v}>version {v}</option>)}
        </select></label>
        <label>Status <select aria-label="Status" value={filters.status ?? ""} onChange={(e) => setFilters({ ...filters, status: (e.target.value || undefined) as "ok" | "day_end_failed" | undefined })}>
          <option value="">any</option><option value="ok">ok</option><option value="day_end_failed">day-end failed</option>
        </select></label>
      </form>
      {err && <div className="card acc-error" role="alert">{err}</div>}
      <section className="card table-card" aria-label="Accounts">
        <table>
          <thead><tr><th>number</th><th className="l">type</th><th>transit</th><th>opened</th><th>open day</th><th className="l">status</th><th>balance</th></tr></thead>
          <tbody>
            {page?.accounts.map((a) => (
              <tr key={a.id} className="acc-row" onClick={() => open(a.id)}>
                <td className="hi"><a href={`?account=${a.id}`} onClick={(e) => { e.preventDefault(); e.stopPropagation(); open(a.id); }}>{a.id}</a></td>
                <td className="l">{a.product} v{a.product_version}</td>
                <td>{a.transit_id}</td><td>{a.opened_on}</td><td>{a.open_day}</td>
                <td className="l">{a.day_end_failed ? <span className="acc-bad">day-end failed {a.day_end_failed}</span> : "ok"}</td>
                <td>{a.balance?.amount ?? "—"}</td>
              </tr>
            ))}
            {page && page.accounts.length === 0 && <tr><td className="l mono-muted" colSpan={7}>No matching account in this stretch{page.next != null ? ": Next searches further." : "."}</td></tr>}
          </tbody>
        </table>
        <div className="acc-pager">
          <button type="button" onClick={prev} disabled={cursors.length <= 1}>Prev</button>
          <button type="button" onClick={() => page?.next != null && next(page.next)} disabled={page?.next == null}>Next</button>
          <span className="mono-muted">{page?.scanned_to != null ? `searched to #${page.scanned_to}` : page ? "searched to the end" : ""}</span>
        </div>
      </section>
    </div>
  );
}
