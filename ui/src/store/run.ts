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
  /** The last stream failure (stream_closed, bad_event, a network error), or null. */
  error: unknown;
  /** Follow a run: clears the old one, opens its stream, and puts `?run=<id>` in the URL. */
  follow(id: string): void;
  push(s: Snapshot): void;
  ended(final: Status): void;
  setStatus(s: Status): void;
  setFindings(f: Finding[]): void;
}

export interface RunDeps { stream: StreamFn }

export function createRunStore(deps: RunDeps) {
  let handle: { close(): void } | null = null;
  const closeStream = () => { handle?.close(); handle = null; };
  return createStore<RunState>()((set, get) => ({
    runId: null, status: null, snapshots: [], findings: [], streaming: false, error: null,
    follow(id) {
      closeStream();
      set({ runId: id, status: null, snapshots: [], findings: [], streaming: true, error: null });
      // the followed run is in the URL, so a reload (or a shared link) shows it again
      if (typeof history !== "undefined" && typeof location !== "undefined") history.replaceState(null, "", `${location.pathname}?run=${encodeURIComponent(id)}`);
      handle = deps.stream(id, (s) => get().push(s), (f) => get().ended(f), (e) => { closeStream(); set({ streaming: false, error: e }); });
    },
    push(s) {
      const next = [...get().snapshots, s];
      set({ snapshots: next.length > MAX_SNAPSHOTS ? next.slice(next.length - MAX_SNAPSHOTS) : next });
    },
    ended(final) { closeStream(); set({ status: final, streaming: false }); },
    setStatus(status) { set({ status }); },
    setFindings(findings) { set({ findings }); },
  }));
}

export const runStore = createRunStore({ stream: harness.stream });
export const useRun = <T,>(selector: (s: RunState) => T): T => useStore(runStore, selector);
