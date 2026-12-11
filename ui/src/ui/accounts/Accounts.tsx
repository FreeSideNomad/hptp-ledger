import { useEffect, useState } from "react";
import type { Ledger } from "../../api/ledger";
import { AccountDetail } from "./AccountDetail";
import { AccountList } from "./AccountList";

/** The account number in `?account=`, if any. */
export function accountInUrl(search = location.search): number | null {
  const v = new URLSearchParams(search).get("account");
  const n = v === null ? NaN : Number(v);
  return Number.isInteger(n) && n > 0 ? n : null;
}

function setUrl(id: number | null) {
  const p = new URLSearchParams(location.search);
  if (id === null) p.delete("account"); else p.set("account", String(id));
  const q = p.toString();
  history.replaceState(null, "", location.pathname + (q ? "?" + q : ""));
}

/** The Accounts screen: the list, or one account (`?account=N`). */
export function Accounts({ ledger }: { ledger: Ledger }) {
  const [id, setId] = useState<number | null>(accountInUrl);
  useEffect(() => setUrl(id), [id]);
  return id === null
    ? <AccountList ledger={ledger} open={setId} />
    : <AccountDetail key={id} ledger={ledger} id={id} back={() => setId(null)} />;
}
