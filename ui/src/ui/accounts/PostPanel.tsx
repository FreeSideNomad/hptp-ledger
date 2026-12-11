import { useState } from "react";
import { LedgerError, type AccountDetail, type Decided, type Kind, type Ledger, type Preview, type PreviewOutcome, type StateView } from "../../api/ledger";
import { amountOf, changed, names, newTxnId } from "./format";
import { PostingsTable } from "./PostingsTable";

/** What a preview or a commit says, in a line. */
function outcomeText(o: PreviewOutcome | Decided["body"]): string {
  switch (o.status) {
    case "accepted": return `accepted: booked ${o.booking_date}, value ${o.value_date}`;
    case "rejected": return `rejected: ${o.reason} (${o.rule})`;
    case "under_repair":
    case "account_under_repair": return `under repair: the day-end of ${o.day} failed`;
    case "already_decided": return `already decided with this txn_id: ${outcomeText(o.outcome)}`;
  }
}
const tone = (status: string) => (status === "accepted" ? "acc-good" : status === "rejected" ? "acc-bad" : "acc-warn");

/** Positions, value-dated days and the pending day-end before and after, changed cells marked. */
export function BeforeAfter({ before, after }: { before: StateView; after: StateView }) {
  const cols = names(before.positions, after.positions);
  const days = [...new Set([...before.days.map((d) => d.day), ...after.days.map((d) => d.day)])].sort();
  const row = (label: string, b: StateView["positions"] | undefined, a: StateView["positions"] | undefined) => (
    <tr key={label}><td className="l">{label}</td>{cols.map((c) => {
      const x = amountOf(b, c), y = amountOf(a, c);
      return <td key={c} className={changed(x, y) ? "acc-changed" : undefined} title={changed(x, y) ? `was ${x ?? "—"}` : undefined}>
        {changed(x, y) ? <><s>{x ?? "—"}</s> {y ?? "—"}</> : (y ?? "—")}</td>;
    })}</tr>
  );
  return (
    <table aria-label="Before and after">
      <thead><tr><th className="l">as of</th>{cols.map((c) => <th key={c}>{c}</th>)}</tr></thead>
      <tbody>
        {row("now", before.positions, after.positions)}
        {days.map((d) => row(`start of ${d}`, before.days.find((x) => x.day === d)?.positions, after.days.find((x) => x.day === d)?.positions))}
        {(before.pending || after.pending) && row(`tonight (${after.pending?.day ?? before.pending?.day})`, before.pending?.positions, after.pending?.positions)}
      </tbody>
    </table>
  );
}

/** Post a deposit or withdrawal: preview it through the engine, then commit or cancel; or
 *  commit at once. One txn_id per form state (spec D3): a fresh one when the kind, amount or
 *  value date changes and after a decided commit; kept after an unknown outcome, so a retry is
 *  the same command. */
export function PostPanel({ ledger, account, committed }: { ledger: Ledger; account: AccountDetail; committed: () => void }) {
  const [kind, setKind] = useState<Kind>("deposit");
  const [amount, setAmount] = useState("");
  const [valueDate, setValueDate] = useState(account.business_date);
  const [txnId, setTxnId] = useState(newTxnId);
  const [busy, setBusy] = useState(false);
  const [preview, setPreview] = useState<Preview | null>(null);
  const [decided, setDecided] = useState<Decided | null>(null);
  const [err, setErr] = useState<{ text: string; retry: boolean } | null>(null);

  const edit = <T,>(set: (v: T) => void) => (v: T) => { set(v); setTxnId(newTxnId()); setPreview(null); setDecided(null); setErr(null); };
  const body = () => ({ txn_id: txnId, amount: amount.trim(), value_date: valueDate });
  const fail = (e: unknown) => {
    const le = e instanceof LedgerError ? e : null;
    setErr({ text: le ? le.message : String(e), retry: le?.retry ?? false });
  };

  async function doPreview() {
    setBusy(true); setErr(null); setDecided(null);
    try { setPreview(await ledger.preview(account.id, kind, body())); } catch (e) { setPreview(null); fail(e); } finally { setBusy(false); }
  }
  async function doCommit() {
    setBusy(true); setErr(null);
    try {
      const d = await ledger.post(account.id, kind, body());
      setDecided(d);
      setPreview(null);
      if (d.body.status !== "account_under_repair") setTxnId(newTxnId());
      committed();
    } catch (e) { fail(e); } finally { setBusy(false); }
  }

  return (
    <section className="card acc-wide" aria-label="Post">
      <div className="cap"><span>post a transaction</span><span className="mono-muted">txn {txnId.slice(0, 8)}…</span></div>
      <form className="acc-filters" onSubmit={(e) => { e.preventDefault(); void doPreview(); }}>
        <label>Kind <select aria-label="Kind" value={kind} onChange={(e) => edit(setKind)(e.target.value as Kind)}>
          <option value="deposit">deposit</option><option value="withdrawal">withdrawal</option></select></label>
        <label>Amount <input aria-label="Amount" inputMode="decimal" value={amount} placeholder="100.00" onChange={(e) => edit(setAmount)(e.target.value)} /></label>
        <label>Value date <input aria-label="Value date" type="date" value={valueDate} min={account.earliest_value_date} max={account.business_date}
          onChange={(e) => edit(setValueDate)(e.target.value)} /></label>
        <button type="submit" disabled={busy || amount.trim() === ""}>Preview</button>
        <button type="button" onClick={() => void doCommit()} disabled={busy || amount.trim() === ""}>{preview ? "Commit" : "Commit without preview"}</button>
        {preview && <button type="button" onClick={() => setPreview(null)} disabled={busy}>Cancel</button>}
      </form>
      <div className="mono-muted">Business date {account.business_date}; a value date from {account.earliest_value_date}.</div>
      {err && <div className="acc-error" role="alert">{err.text}{err.retry && " The outcome is unknown: Commit again sends the same command."}</div>}
      {decided && <div className={`acc-outcome ${tone(decided.body.status)}`} role="status">Committed: {outcomeText(decided.body)}</div>}
      {preview && (
        <div className="acc-preview" aria-label="Preview">
          <div className={`acc-outcome ${tone(preview.outcome.status)}`} role="status">Preview: {outcomeText(preview.outcome)}
            {preview.as_of != null && <span className="mono-muted"> · as of version {preview.as_of}</span>}</div>
          {preview.rolled.length > 0 && (
            <div className="acc-note">The account is not rolled: the command closes {preview.rolled.map((d) => d.day).join(", ")} first.</div>
          )}
          {preview.rolled.map((d) => d.postings.length > 0 && (
            <div key={d.day}><div className="acc-sub">day-end {d.day}</div><PostingsTable postings={d.postings} /></div>
          ))}
          {preview.postings.length > 0 && <><div className="acc-sub">what the command books</div><PostingsTable postings={preview.postings} /></>}
          {preview.before && preview.after && <><div className="acc-sub">before → after</div><div className="table-card"><BeforeAfter before={preview.before} after={preview.after} /></div></>}
        </div>
      )}
    </section>
  );
}
