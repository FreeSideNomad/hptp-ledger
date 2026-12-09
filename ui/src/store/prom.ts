import { createStore, useStore } from "zustand";
import { poll, type PollResult } from "../prom/queries";

export interface PromState {
  values: PollResult;
  /** Epoch ms of the last poll that answered at all; null until one has. */
  updatedAt: number | null;
  set(values: PollResult, at?: number): void;
  clear(): void;
}

export function createPromStore() {
  return createStore<PromState>()((set) => ({
    values: {}, updatedAt: null,
    set: (values, at = Date.now()) =>
      set({ values, updatedAt: Object.values(values).some((v) => v !== null) ? at : null }),
    clear: () => set({ values: {}, updatedAt: null }),
  }));
}

export const promStore = createPromStore();
export const useProm = <T,>(selector: (s: PromState) => T): T => useStore(promStore, selector);

/** Polls once a second, outside React, while `active()` says a run is going. Returns a stop function. */
export function startPoller(
  runStartedAtMs: () => number | undefined,
  active: () => boolean,
  store = promStore,
  intervalMs = 1000,
  pollFn: typeof poll = poll,
): () => void {
  let stopped = false;
  let busy = false;
  const tick = async () => {
    if (stopped || busy || !active()) return;
    busy = true;
    try { store.getState().set(await pollFn("/prom", { runStartedAtMs: runStartedAtMs(), nowMs: Date.now() })); }
    finally { busy = false; }
  };
  const timer = setInterval(tick, intervalMs);
  void tick();
  return () => { stopped = true; clearInterval(timer); };
}
