import { createStore, useStore } from "zustand";
import { harness } from "../api/harness";
import { isEnded, type Results, type RunListItem, type Status } from "../api/types";
import { historyStore } from "./history";

/** Ended runs the picker lists. */
export const RECENT = 10;

export interface RunsDeps {
  list: () => Promise<RunListItem[]>;
  status: (id: string) => Promise<Status>;
  /** A run's results; cached by the caller (the history store's `loadResults`). */
  results: (id: string) => Promise<Results>;
}

export interface RunsState {
  runs: RunListItem[];
  /** The latest status of each running run. */
  statuses: Record<string, Status>;
  /** Runs whose results failed to load: not asked again. */
  failed: Record<string, true>;
  error: string | null;
  refresh(): Promise<void>;
  /** Refresh now and every `pollMs` until `stop()`. */
  start(pollMs?: number): void;
  stop(): void;
}

const newestFirst = (a: RunListItem, b: RunListItem) => b.started_at.localeCompare(a.started_at);
/** The runs not ended, newest first. */
export const running = (runs: RunListItem[]): RunListItem[] => runs.filter((r) => !isEnded(r.state)).sort(newestFirst);
/** The `RECENT` newest ended runs. */
export const recent = (runs: RunListItem[]): RunListItem[] => runs.filter((r) => isEnded(r.state)).sort(newestFirst).slice(0, RECENT);

export function createRunsStore(deps: RunsDeps) {
  let timer: ReturnType<typeof setInterval> | null = null;
  return createStore<RunsState>()((set, get) => ({
    runs: [], statuses: {}, failed: {}, error: null,
    async refresh() {
      let runs: RunListItem[];
      try { runs = await deps.list(); } catch (e) { set({ error: e instanceof Error ? e.message : String(e) }); return; }
      set({ runs, error: null });
      const live = running(runs);
      const statuses = await Promise.all(live.map((r) => deps.status(r.run_id).then((s) => [r.run_id, s] as const, () => null)));
      set({ statuses: Object.fromEntries(statuses.filter((x) => x !== null)) });
      for (const r of recent(runs)) {
        if (get().failed[r.run_id]) continue;
        deps.results(r.run_id).catch(() => set((s) => ({ failed: { ...s.failed, [r.run_id]: true } })));
      }
    },
    start(pollMs = 2000) {
      get().stop();
      void get().refresh();
      timer = setInterval(() => void get().refresh(), pollMs);
    },
    stop() { if (timer) clearInterval(timer); timer = null; },
  }));
}

export const runsStore = createRunsStore({
  list: () => harness.runs(),
  status: (id) => harness.status(id),
  results: (id) => historyStore.getState().loadResults(id),
});
export const useRuns = <T,>(selector: (s: RunsState) => T): T => useStore(runsStore, selector);
