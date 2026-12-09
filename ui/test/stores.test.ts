import { describe, expect, test } from "bun:test";
import { renderHook, act } from "@testing-library/react";
import { createRunStore, MAX_SNAPSHOTS } from "../src/store/run";
import { createHistoryStore, MAX_SELECTED } from "../src/store/history";
import { createPromStore } from "../src/store/prom";
import { HarnessError } from "../src/api/harness";
import { startPoller } from "../src/store/prom";
import { useStore } from "zustand";
import type { Snapshot, Status, Results } from "../src/api/types";
import { fixture } from "./fixtures";

const fakeStream = () => {
  const h: { onError?: (e: unknown) => void; onSnapshot?: (s: Snapshot) => void; onEnded?: (s: Status) => void; closed: number; id?: string } = { closed: 0 };
  const stream = (id: string, onSnapshot: (s: Snapshot) => void, onEnded: (s: Status) => void, onError?: (e: unknown) => void) => {
    h.id = id; h.onError = onError; h.onSnapshot = onSnapshot; h.onEnded = onEnded;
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
    for (let i = 0; i < MAX_SNAPSHOTS + 1; i++) h.onSnapshot!({ ...base, at: new Date(i * 1000).toISOString() });
    const snaps = store.getState().snapshots;
    expect(MAX_SNAPSHOTS).toBe(300);
    expect(snaps.length).toBe(300);
    expect(snaps[0]!.at).toBe("1970-01-01T00:00:01.000Z");
    expect(snaps.at(-1)!.at).toBe("1970-01-01T00:05:00.000Z");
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

  test("a stream error sets streaming=false, records the error and closes the stream", () => {
    const { h, stream } = fakeStream();
    const store = createRunStore({ stream });
    store.getState().follow("r1");
    const err = new HarnessError("stream_closed", "closed", 0);
    h.onError!(err);
    expect(store.getState().streaming).toBe(false);
    expect(store.getState().error).toBe(err);
    expect(h.closed).toBe(1);
    store.getState().follow("r2");
    expect(store.getState().error).toBeNull();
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

describe("startPoller", () => {
  test("polls only while active() is true, and skips a tick while one is in flight", async () => {
    const store = createPromStore();
    let active = false, calls = 0, release!: () => void;
    const pollFn = (async () => { calls++; await new Promise<void>((r) => { release = r; }); return { "a.b": null }; }) as any;
    const stop = startPoller(() => undefined, () => active, store, 10, pollFn);
    await Bun.sleep(40);
    expect(calls).toBe(0);                 // gate closed
    active = true;
    await Bun.sleep(60);
    expect(calls).toBe(1);                 // several ticks passed while the first poll was busy
    release();
    await Bun.sleep(30);
    expect(calls).toBeGreaterThanOrEqual(2);
    stop();
    const n = calls; release?.(); await Bun.sleep(40);
    expect(calls).toBeLessThanOrEqual(n + 1);
  });
});
