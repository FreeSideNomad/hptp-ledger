import { createStore, useStore } from "zustand";
import { harness } from "../api/harness";
import type { ProfileReport, Results, RunListItem } from "../api/types";

export const MAX_SELECTED = 6;

export interface HistoryDeps {
  runs: () => Promise<RunListItem[]>;
  results: (id: string) => Promise<Results>;
  /** `GET /runs/{id}/profile`; absent in tests that do not use profile metrics. */
  profile?: (id: string) => Promise<ProfileReport>;
}

export interface HistoryState {
  runs: RunListItem[];
  /** results(id) per run id, kept forever: a result never changes. */
  results: Record<string, Results>;
  /** profile.json per run id; null when the run has none (a run from before profiling, or a 404). */
  profiles: Record<string, ProfileReport | null>;
  selected: string[];
  metric: string;
  filters: Record<string, string>;
  loadRuns(): Promise<void>;
  loadResults(id: string): Promise<Results>;
  /** Loads a run's profile once; a failure is remembered as null. */
  loadProfile(id: string): Promise<ProfileReport | null>;
  /** Toggles; selecting a seventh run is ignored. */
  select(id: string): void;
  setMetric(m: string): void;
  setFilter(key: string, value: string | null): void;
}

export function createHistoryStore(deps: HistoryDeps) {
  const inflight = new Map<string, Promise<Results>>();
  const inflightProfile = new Map<string, Promise<ProfileReport | null>>();
  return createStore<HistoryState>()((set, get) => ({
    runs: [], results: {}, profiles: {}, selected: [], metric: "published_per_s_median", filters: {},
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
    loadProfile(id) {
      const have = get().profiles[id];
      if (have !== undefined) return Promise.resolve(have);
      let p = inflightProfile.get(id);
      if (!p) {
        p = (deps.profile ? deps.profile(id) : Promise.reject(new Error("no profile source"))).then((r): ProfileReport | null => r, () => null).then((r) => {
          set((s) => ({ profiles: { ...s.profiles, [id]: r } }));
          inflightProfile.delete(id);
          return r;
        });
        inflightProfile.set(id, p);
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

export const historyStore = createHistoryStore({ runs: () => harness.runs(), results: (id) => harness.results(id), profile: (id) => harness.profile(id) });
export const useHistory = <T,>(selector: (s: HistoryState) => T): T => useStore(historyStore, selector);
