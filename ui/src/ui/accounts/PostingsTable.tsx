import type { Entry, PostingView } from "../../api/ledger";

/** Postings, adjustments and system postings marked; with booking date and txn_id when known. */
export function PostingsTable({ postings }: { postings: Array<PostingView | Entry> }) {
  const booked = postings.some((p) => "booking_date" in p);
  return (
    <div className="table-card">
      <table aria-label="Postings">
        <thead><tr><th>seq</th><th className="l">type</th>{booked && <th>booked</th>}<th>value</th><th>amount</th><th className="l">marks</th>{booked && <th className="l">txn</th>}</tr></thead>
        <tbody>{postings.map((p) => (
          <tr key={p.sequence} className={p.adjustment ? "acc-adj" : p.system_generated ? "acc-sys" : undefined}>
            <td>{p.sequence}</td>
            <td className="l">{p.transaction_type}</td>
            {booked && <td>{"booking_date" in p ? p.booking_date : ""}</td>}
            <td>{p.value_date}</td>
            <td>{p.amount}</td>
            <td className="l">{[p.adjustment && "adjustment", p.system_generated && "system", p.parent != null && `of #${p.parent}`].filter(Boolean).join(", ")}</td>
            {booked && <td className="l mono-muted">{"txn_id" in p && p.txn_id ? p.txn_id.slice(0, 8) + "…" : ""}</td>}
          </tr>
        ))}</tbody>
      </table>
    </div>
  );
}
