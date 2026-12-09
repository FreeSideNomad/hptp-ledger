import { createStore, useStore } from "zustand";
import { harness } from "../api/harness";
import type { Results, RunListItem } from "../api/types";

export const MAX_SELECTED = 6;

export interface HistoryDeps {
  runs: () => Promise<RunListItem[]>;
  results: (id: string) => Promise<Results>;
}

export interface HistoryState {
  runs: RunListItem[];
  /** results(id) per run id, kept forever: a result never changes. */
  results: Record<string, Results>;
  selected: string[];
  metric: string;
  filters: Record<string, string>;
  loadRuns(): Promise<void>;
  loadResults(id: string): Promise<Results>;
  /** Toggles; selecting a seventh run is ignored. */
  select(id: string): void;
  setMetric(m: string): void;
  setFilter(key: string, value: string | null): void;
}

export function createHistoryStore(deps: HistoryDeps) {
  const inflight = new Map<string, Promise<Results>>();
  return createStore<HistoryState>()((set, get) => ({
    runs: [], results: {}, selected: [], metric: "published_per_s_median", filters: {},
    async loadRuns() { set({ runs: await deps.runs() }); },
    loadResults(id) {
      const cached = get().results[id];
      if (cached) return Promise.resolve(cached);
      let p = inflight.get(id);
      if (!p) {
        p = deps.results(id).then(
          (r) => { set((s) => ({ results: { ...s.results, [id]: r } })); inflight.delete(id); return r; },
          (e) => { inflight.delete(id); throw e; },
        );
        inflight.set(id, p);
      }
      return p;
    },
    select(id) {
      const { selected } = get();
      if (selected.includes(id)) set({ selected: selected.filter((x) => x !== id) });
      else if (selected.length < MAX_SELECTED) set({ selected: [...selected, id] });
    },
    setMetric(metric) { set({ metric }); },
    setFilter(key, value) {
      const filters = { ...get().filters };
      if (value === null) delete filters[key]; else filters[key] = value;
      set({ filters });
    },
  }));
}

export const historyStore = createHistoryStore({ runs: () => harness.runs(), results: (id) => harness.results(id) });
export const useHistory = <T,>(selector: (s: HistoryState) => T): T => useStore(historyStore, selector);
