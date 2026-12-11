// Display helpers for the account pages. Money is the ledger's decimal string, shown as it
// comes; nothing here does arithmetic on it (spec D9).
import type { Day, Position } from "../../api/ledger";

/** `day` plus `n` days, `YYYY-MM-DD` (calendar arithmetic, in UTC). */
export function addDays(day: Day, n: number): Day {
  const d = new Date(day + "T00:00:00Z");
  d.setUTCDate(d.getUTCDate() + n);
  return d.toISOString().slice(0, 10);
}

/** The amount of position `name` in `ps`, or undefined. */
export const amountOf = (ps: Position[] | undefined, name: string): string | undefined => ps?.find((p) => p.name === name)?.amount;

/** The position names of several lists, in first-seen order. */
export function names(...lists: Array<Position[] | undefined>): string[] {
  const out: string[] = [];
  for (const l of lists) for (const p of l ?? []) if (!out.includes(p.name)) out.push(p.name);
  return out;
}

/** Whether two decimal strings differ as text (the ledger normalises them). */
export const changed = (a: string | undefined, b: string | undefined): boolean => (a ?? "") !== (b ?? "");

/** A decimal string for a chart: a number, which is only drawn, never added up. */
export const plotted = (s: string | undefined): number | null => (s === undefined ? null : Number(s));

/** A fresh txn_id for a command. */
export const newTxnId = (): string => crypto.randomUUID();
