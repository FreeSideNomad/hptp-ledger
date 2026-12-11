import { create } from "zustand";
import type { Kind } from "../api/ledger";

export interface AccountFilters {
  /** `from`: the number to jump to (the first page starts at it). */
  from?: number;
  version?: number;
  status?: "ok" | "day_end_failed";
}

/** A commit whose outcome is unknown (a 503 without a decision, a network error): sending the
 *  same values again must reuse its txn_id, so a retry is the same command (spec D3). */
export interface UnknownCommit { kind: Kind; amount: string; value_date: string; txn_id: string }

const KEY = "hptp-unknown-commits";
function loadUnknown(): Record<number, UnknownCommit> {
  try { return JSON.parse(sessionStorage.getItem(KEY) ?? "{}") as Record<number, UnknownCommit>; } catch { return {}; }
}
function saveUnknown(u: Record<number, UnknownCommit>) {
  try { sessionStorage.setItem(KEY, JSON.stringify(u)); } catch { /* storage off: kept in memory only */ }
}

/** The account list's place (its filters and the cursors of the pages before the current one,
 *  so returning from an account keeps the page), and each account's unknown commit, kept in
 *  sessionStorage so leaving the account or reloading does not lose it. */
interface AccountsState {
  filters: AccountFilters;
  /** `after` of each page shown so far; the last is the current page's (undefined: the first). */
  cursors: Array<number | undefined>;
  unknown: Record<number, UnknownCommit>;
  setFilters(f: AccountFilters): void;
  next(after: number): void;
  prev(): void;
  keepUnknown(account: number, c: UnknownCommit): void;
  /** Forget `account`'s unknown commit, if it is `txnId`'s: it has been decided. */
  decided(account: number, txnId: string): void;
}

export const useAccounts = create<AccountsState>((set) => ({
  filters: {},
  cursors: [undefined],
  unknown: loadUnknown(),
  setFilters: (filters) => set({ filters, cursors: [undefined] }),
  next: (after) => set((s) => ({ cursors: [...s.cursors, after] })),
  prev: () => set((s) => ({ cursors: s.cursors.length > 1 ? s.cursors.slice(0, -1) : s.cursors })),
  keepUnknown: (account, c) => set((s) => { const unknown = { ...s.unknown, [account]: c }; saveUnknown(unknown); return { unknown }; }),
  decided: (account, txnId) => set((s) => {
    if (s.unknown[account]?.txn_id !== txnId) return s;
    const unknown = { ...s.unknown };
    delete unknown[account];
    saveUnknown(unknown);
    return { unknown };
  }),
}));
