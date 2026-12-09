import { createStore, useStore } from "zustand";
import { harness, type StreamFn } from "../api/harness";
import type { Finding, Snapshot, Status } from "../api/types";

export const MAX_SNAPSHOTS = 300;

export interface RunState {
  runId: string | null;
  status: Status | null;
  snapshots: Snapshot[];
  findings: Finding[];
  streaming: boolean;
  /** Follow a run: clears the old one, opens its stream. */
  follow(id: string): void;
  push(s: Snapshot): void;
  ended(final: Status): void;
  setStatus(s: Status): void;
  setFindings(f: Finding[]): void;
  /** Stops following without ending the run (the run goes on; the browser is only a viewer). */
  unfollow(): void;
}

export interface RunDeps { stream: StreamFn }

export function createRunStore(deps: RunDeps) {
  let handle: { close(): void } | null = null;
  const closeStream = () => { handle?.close(); handle = null; };
  return createStore<RunState>()((set, get) => ({
    runId: null, status: null, snapshots: [], findings: [], streaming: false,
    follow(id) {
      closeStream();
      set({ runId: id, status: null, snapshots: [], findings: [], streaming: true });
      handle = deps.stream(id, (s) => get().push(s), (f) => get().ended(f), () => set({ streaming: false }));
    },
    push(s) {
      const next = [...get().snapshots, s];
      set({ snapshots: next.length > MAX_SNAPSHOTS ? next.slice(next.length - MAX_SNAPSHOTS) : next });
    },
    ended(final) { closeStream(); set({ status: final, streaming: false }); },
    setStatus(status) { set({ status }); },
    setFindings(findings) { set({ findings }); },
    unfollow() { closeStream(); set({ streaming: false }); },
  }));
}

export const runStore = createRunStore({ stream: harness.stream });
export const useRun = <T,>(selector: (s: RunState) => T): T => useStore(runStore, selector);
