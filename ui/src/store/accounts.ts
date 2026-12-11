import { create } from "zustand";

export interface AccountFilters {
  /** `from`: the number to jump to (the first page starts at it). */
  from?: number;
  version?: number;
  status?: "ok" | "day_end_failed";
}

/** The account list's place: its filters and the stack of cursors of the pages before the
 *  current one, so returning from an account keeps the page. */
interface AccountsState {
  filters: AccountFilters;
  /** `after` of each page shown so far; the last is the current page's (undefined: the first). */
  cursors: Array<number | undefined>;
  setFilters(f: AccountFilters): void;
  next(after: number): void;
  prev(): void;
}

export const useAccounts = create<AccountsState>((set) => ({
  filters: {},
  cursors: [undefined],
  setFilters: (filters) => set({ filters, cursors: [undefined] }),
  next: (after) => set((s) => ({ cursors: [...s.cursors, after] })),
  prev: () => set((s) => ({ cursors: s.cursors.length > 1 ? s.cursors.slice(0, -1) : s.cursors })),
}));
