import { describe, expect, test } from "bun:test";
import { renderHook, act } from "@testing-library/react";
import { createRunStore, MAX_SNAPSHOTS } from "../src/store/run";
import { createHistoryStore, MAX_SELECTED } from "../src/store/history";
import { createPromStore } from "../src/store/prom";
import { useStore } from "zustand";
import type { Snapshot, Status, Results } from "../src/api/types";
import { fixture } from "./fixtures";

const fakeStream = () => {
  const h: { onSnapshot?: (s: Snapshot) => void; onEnded?: (s: Status) => void; closed: number; id?: string } = { closed: 0 };
  const stream = (id: string, onSnapshot: (s: Snapshot) => void, onEnded: (s: Status) => void) => {
    h.id = id; h.onSnapshot = onSnapshot; h.onEnded = onEnded;
    return { close: () => { h.closed++; }, closed: false, done: Promise.resolve() };
  };
  return { h, stream };
};

describe("run store", () => {
  test("a snapshot appends, and the 301st drops the first", async () => {
    const { h, stream } = fakeStream();
    const store = createRunStore({ stream });
    const base = await fixture<Snapshot>("runs-id-metrics.json");
    store.getState().follow("r1");
    for (let i = 0; i < MAX_SNAPSHOTS + 1; i++) h.onSnapshot!({ ...base, at: i });
    const snaps = store.getState().snapshots;
    expect(MAX_SNAPSHOTS).toBe(300);
    expect(snaps.length).toBe(300);
    expect(snaps[0]!.at).toBe(1);
    expect(snaps.at(-1)!.at).toBe(300);
  });

  test("ended sets the final status and stops the stream", async () => {
    const { h, stream } = fakeStream();
    const store = createRunStore({ stream });
    const status = await fixture<Status>("runs-id-ended.json");
    store.getState().follow("r1");
    h.onEnded!(status);
    expect(store.getState().status).toEqual(status);
    expect(store.getState().streaming).toBe(false);
    expect(h.closed).toBe(1);
  });

  test("follow replaces an earlier stream and clears the old run's snapshots", async () => {
    const { h, stream } = fakeStream();
    const store = createRunStore({ stream });
    const base = await fixture<Snapshot>("runs-id-metrics.json");
    store.getState().follow("r1"); h.onSnapshot!(base);
    store.getState().follow("r2");
    expect(h.closed).toBe(1);
    expect(store.getState().snapshots).toEqual([]);
    expect(store.getState().runId).toBe("r2");
  });
});

describe("history store", () => {
  test("select(id) toggles, and is visible to every subscriber", () => {
    const store = createHistoryStore({ runs: async () => [], results: async () => ({}) as Results });
    const seenA: string[][] = []; const seenB: string[][] = [];
    store.subscribe((s) => seenA.push(s.selected));
    store.subscribe((s) => seenB.push(s.selected));
    const hook1 = renderHook(() => useStore(store, (s) => s.selected));
    const hook2 = renderHook(() => useStore(store, (s) => s.selected.includes("a")));
    act(() => store.getState().select("a"));
    expect(seenA.at(-1)).toEqual(["a"]);
    expect(seenB.at(-1)).toEqual(["a"]);
    expect(hook1.result.current).toEqual(["a"]);
    expect(hook2.result.current).toBe(true);
    act(() => store.getState().select("a"));
    expect(hook1.result.current).toEqual([]);
    expect(hook2.result.current).toBe(false);
  });

  test("at most 6 are selected", () => {
    const store = createHistoryStore({ runs: async () => [], results: async () => ({}) as Results });
    for (const id of "abcdefgh") store.getState().select(id);
    expect(MAX_SELECTED).toBe(6);
    expect(store.getState().selected).toEqual(["a", "b", "c", "d", "e", "f"]);
  });

  test("results(id) is fetched once per id, even when asked together, and cached", async () => {
    let calls = 0;
    const r = await fixture<Results>("runs-id-results.json");
    const store = createHistoryStore({ runs: async () => [], results: async () => { calls++; await Bun.sleep(5); return r; } });
    const [a, b] = await Promise.all([store.getState().loadResults("x"), store.getState().loadResults("x")]);
    await store.getState().loadResults("x");
    expect(calls).toBe(1);
    expect(a).toBe(r); expect(b).toBe(r);
    expect(store.getState().results["x"]).toBe(r);
  });

  test("a failed results fetch is not cached", async () => {
    let calls = 0;
    const store = createHistoryStore({ runs: async () => [], results: async () => { calls++; throw new Error("no"); } });
    await store.getState().loadResults("x").catch(() => {});
    await store.getState().loadResults("x").catch(() => {});
    expect(calls).toBe(2);
  });

  test("metric and filters are held in the store", () => {
    const store = createHistoryStore({ runs: async () => [], results: async () => ({}) as Results });
    store.getState().setMetric("accept_p99_ms");
    store.getState().setFilter("profile", "smoke");
    expect(store.getState().metric).toBe("accept_p99_ms");
    expect(store.getState().filters).toEqual({ profile: "smoke" });
  });
});

describe("prom store", () => {
  test("a poll result replaces the values", () => {
    const store = createPromStore();
    store.getState().set({ "intake.by_status": [{ labels: { status: "202" }, value: 5 }], "rolls.by": null });
    expect(store.getState().values["rolls.by"]).toBeNull();
    expect(store.getState().values["intake.by_status"]![0]!.value).toBe(5);
  });
});
