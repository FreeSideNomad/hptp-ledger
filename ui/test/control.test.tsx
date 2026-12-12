import { afterEach, beforeEach, describe, expect, mock, test } from "bun:test";
import { act, cleanup, fireEvent, render, waitFor, within } from "@testing-library/react";
import { createStore } from "zustand";
import { HarnessError } from "../src/api/harness";
import type { Profile, StackState, Status } from "../src/api/types";
import { StartForm, workersTotalError, type ControlApi } from "../src/ui/control/ControlPanel";
import { DEFAULT_PLAN } from "../src/stair/plan";
import { createRunStore } from "../src/store/run";
import { fixture } from "./fixtures";

let profiles: Profile[], status: Status, stackAns: StackState;
let api: { [K in keyof ControlApi]: ReturnType<typeof mock> };
let store: ReturnType<typeof createRunStore>;
let followed: string[];

beforeEach(async () => {
  profiles = await fixture<Profile[]>("profiles.json");
  status = await fixture<Status>("runs-id.json");
  stackAns = { stack: "deployed", fresh: true, reasons: [], reset: null, current_run: null };
  followed = [];
  api = {
    profiles: mock(async () => profiles),
    stack: mock(async () => stackAns),
    resetStack: mock(async () => { stackAns = { ...stackAns, fresh: false, reset: { state: "running", step: "down -v" }, current_run: null }; }),
    start: mock(async () => "run-new"),
  };
  store = createRunStore({ stream: () => ({ close() {}, closed: false, done: Promise.resolve() }) });
  const follow = store.getState().follow;
  store.setState({ follow: (id: string) => { followed.push(id); follow(id); } });
});
afterEach(cleanup);

const mount = async (first = "smoke") => {
  const r = render(<StartForm api={api as unknown as ControlApi} store={store} pollMs={20} />);
  await waitFor(() => expect(api.profiles).toHaveBeenCalled());
  await r.findByRole("button", { name: first });
  return r;
};
const runningNow = () => store.setState({ runId: "r1", status: { ...status, state: "running" } });

describe("StartForm start", () => {
  test("Start sends the chosen profile and the overrides that were set, and follows the run", async () => {
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: "throughput" }));
    fireEvent.click(within(r.getByRole("group", { name: "batch workers" })).getByRole("button", { name: "8" }));
    fireEvent.click(within(r.getByRole("group", { name: "accounts" })).getByRole("button", { name: "10k" }));
    fireEvent.click(within(r.getByRole("group", { name: "commands per account per day" })).getByRole("button", { name: "20" }));
    fireEvent.click(r.getByRole("button", { name: "open loop" }));
    fireEvent.click(within(r.getByRole("group", { name: "rate" })).getByRole("button", { name: "20k" }));
    fireEvent.change(r.getByLabelText("seed"), { target: { value: "42" } });
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalledTimes(1));
    expect(api.start.mock.calls[0]).toEqual(["throughput", 42, { workers: 8, accounts: 10_000, commands_per_day: 20, shape: { open: { rate: 20_000 } } }]);
    await waitFor(() => expect(followed).toEqual(["run-new"]));
    expect(store.getState().runId).toBe("run-new");
  });
  test("closed loop sends C", async () => {
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: "closed loop" }));
    fireEvent.click(within(r.getByRole("group", { name: "C" })).getByRole("button", { name: "512" }));
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]).toEqual(["smoke", undefined, { shape: { closed: { c: 512 } } }]);
  });
  test("unset overrides send nothing", async () => {
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]).toEqual(["smoke", undefined, undefined]);
  });
  test("clicking a chosen pill again unsets it", async () => {
    const r = await mount();
    const w = within(r.getByRole("group", { name: "batch workers" }));
    fireEvent.click(w.getByRole("button", { name: "4" }));
    expect(w.getByRole("button", { name: "4" }).getAttribute("aria-pressed")).toBe("true");
    fireEvent.click(w.getByRole("button", { name: "4" }));
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]![2]).toBeUndefined();
  });
  test("the profile's accounts show on the accounts row, the rest say profile", async () => {
    const r = await mount();
    expect(within(r.getByRole("group", { name: "accounts" })).getByText(/profile: 200/)).toBeTruthy();
    expect(within(r.getByRole("group", { name: "batch workers" })).getByText(/profile/)).toBeTruthy();
  });
});

describe("StartForm worker containers (plan 11)", () => {
  const pick = (r: Awaited<ReturnType<typeof mount>>, group: string, name: string) =>
    fireEvent.click(within(r.getByRole("group", { name: group })).getByRole("button", { name }));
  test("the deployed stack offers 1, 2, 4 and 8 worker containers, and Start sends the one picked", async () => {
    const r = await mount();
    const g = within(await r.findByRole("group", { name: "batch-worker containers" }));
    expect(g.getAllByRole("button").map((b) => b.textContent)).toEqual(["1", "2", "4", "8"]);
    pick(r, "batch workers", "16");
    pick(r, "batch-worker containers", "8");
    expect(r.queryByText(/above 128/)).toBeNull();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]).toEqual(["smoke", undefined, { workers: 16, worker_containers: 8 }]);
  });
  test("with none picked, the deployed stack's default of 1 batch-worker container is shown", async () => {
    const r = await mount();
    const g = await r.findByRole("group", { name: "batch-worker containers" });
    expect(g.querySelector(".lbl .hint")?.textContent).toBe("1");
  });
  test("the local stack does not offer worker containers", async () => {
    stackAns = { ...stackAns, stack: "local" };
    const r = await mount();
    await r.findByText(/local stack/);
    expect(r.queryByRole("group", { name: "batch-worker containers" })).toBeNull();
    expect(r.queryByRole("group", { name: "batch group" })).toBeNull();
  });
  test("the deployed stack offers the batch group, 10 when none is picked, and Start sends the one picked", async () => {
    const r = await mount();
    const g = await r.findByRole("group", { name: "batch group" });
    expect(within(g).getAllByRole("button").map((b) => b.textContent)).toEqual(["1", "5", "10", "20", "50"]);
    expect(g.querySelector(".lbl .hint")?.textContent).toBe("10");
    pick(r, "batch group", "50");
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]).toEqual(["smoke", undefined, { batch_group: 50 }]);
  });
  test("workers × worker containers above 128 is refused with the reason; 128 and below pass", () => {
    expect(workersTotalError(16, 8)).toBeNull();
    expect(workersTotalError(32, 4)).toBeNull();
    expect(workersTotalError(32, 8)).toBe("batch workers 32 × batch-worker containers 8 = 256 is above 128");
    expect(workersTotalError(64, 4)).toBe("batch workers 64 × batch-worker containers 4 = 256 is above 128");
    expect(workersTotalError(null, 8)).toBeNull();
  });
  test("with workers left to the stack's default the panel does not refuse", async () => {
    const r = await mount();
    await r.findByRole("group", { name: "batch-worker containers" });
    pick(r, "batch-worker containers", "8");
    expect((r.getByRole("button", { name: /start run/i }) as HTMLButtonElement).disabled).toBe(false);
  });
});

describe("StartForm errors", () => {
  test("409 run_active says a run is going and links to the run_id it names", async () => {
    api.start = mock(async () => { throw new HarnessError("run_active", "run live-1 is not ended", 409, "live-1"); });
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    expect(await r.findByText(/a run is going/i)).toBeTruthy();
    const link = await r.findByRole("link", { name: /follow live-1/ });
    expect(link.getAttribute("href")).toBe("?run=live-1");
    fireEvent.click(link);
    expect(followed).toEqual(["live-1"]);
  });
  test("409 run_active on Reset links to the run it names too", async () => {
    stackAns = { stack: "deployed", fresh: false, reasons: ["x"], reset: null, current_run: null };
    api.resetStack = mock(async () => { throw new HarnessError("run_active", "run live-2 is not ended", 409, "live-2"); });
    const r = await mount();
    await waitFor(() => expect((r.getByRole("button", { name: /reset stack/i }) as HTMLButtonElement).disabled).toBe(false));
    fireEvent.click(r.getByRole("button", { name: /reset stack/i }));
    expect(await r.findByRole("link", { name: /follow live-2/ })).toBeTruthy();
  });
  test("409 stack_not_fresh shows the reasons and the Reset", async () => {
    stackAns = { stack: "deployed", fresh: true, reasons: [], reset: null, current_run: null };
    api.start = mock(async () => {
      stackAns = { stack: "deployed", fresh: false, reasons: ["ledger_entry has 1204 rows", "topic events has 1204 records"], reset: null, current_run: null };
      throw new HarnessError("stack_not_fresh", "the stack is not fresh", 409);
    });
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    expect(await r.findByText(/ledger_entry has 1204 rows/)).toBeTruthy();
    expect(r.getByText(/topic events has 1204 records/)).toBeTruthy();
    expect(r.getByText(/the stack is not fresh/)).toBeTruthy();
    expect((r.getByRole("button", { name: /reset stack/i }) as HTMLButtonElement).disabled).toBe(false);
  });
  test("409 stack_not_fresh in the fallback shows the command", async () => {
    api.stack = mock(async () => { throw new HarnessError("http_404", "HTTP 404", 404); });
    api.start = mock(async () => { throw new HarnessError("stack_not_fresh", "the stack is not fresh: 5 rows", 409); });
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    expect(await r.findByText(/the stack is not fresh: 5 rows/)).toBeTruthy();
    expect(r.getByText(/docker compose -f deploy\/stack\/compose\.yaml down -v/)).toBeTruthy();
    expect(r.queryByRole("button", { name: /reset stack/i })).toBeNull();
  });
  test("400 bad_override shows the message", async () => {
    api.start = mock(async () => { throw new HarnessError("bad_override", "workers out of range", 400); });
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    expect(await r.findByText(/workers out of range/)).toBeTruthy();
  });
});

describe("StartForm errors of plan 10 (373237f)", () => {
  test("400 bad_request shows the harness's message", async () => {
    api.start = mock(async () => { throw new HarnessError("bad_request", "profile: a profile's name is required", 400); });
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    expect(await r.findByText(/profile: a profile's name is required/)).toBeTruthy();
  });
  test("409 reset_active says a reset is running, shows its progress and disables Start", async () => {
    api.start = mock(async () => {
      stackAns = { stack: "deployed", fresh: false, reasons: ["x"], reset: { state: "running", step: "down -v" }, current_run: null };
      throw new HarnessError("reset_active", "a stack reset is running", 409);
    });
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    expect(await r.findByText(/a stack reset is running.*Start again once it is done/i)).toBeTruthy();
    expect(await r.findByText(/reset running: down -v/)).toBeTruthy();
    expect((r.getByRole("button", { name: /start run/i }) as HTMLButtonElement).disabled).toBe(true);
  });
  test("409 stack_mismatch shows the harness's message", async () => {
    api.start = mock(async () => { throw new HarnessError("stack_mismatch", "profile ci is for the local stack; this server runs the deployed stack", 409); });
    const r = await mount();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    expect(await r.findByText(/profile ci is for the local stack; this server runs the deployed stack/)).toBeTruthy();
  });
  test("Start is disabled while GET /stack shows a reset running, enabled once it is done", async () => {
    stackAns = { stack: "deployed", fresh: false, reasons: ["x"], reset: { state: "running", step: "up -d" }, current_run: null };
    const r = await mount();
    const btn = () => r.getByRole("button", { name: /start run/i }) as HTMLButtonElement;
    await waitFor(() => expect(btn().disabled).toBe(true));
    stackAns = { stack: "deployed", fresh: true, reasons: [], reset: { state: "done", step: "up -d" }, current_run: null };
    await waitFor(() => expect(btn().disabled).toBe(false));
  });
});

describe("StartForm during a run", () => {
  test("pills, seed and Start are disabled (Stop is in the run's header)", async () => {
    const r = await mount();
    act(() => runningNow());
    expect((r.getByRole("button", { name: /start run/i }) as HTMLButtonElement).disabled).toBe(true);
    expect(r.queryByRole("button", { name: /stop/i })).toBeNull();
    for (const b of within(r.getByRole("group", { name: "batch workers" })).getAllByRole("button")) expect((b as HTMLButtonElement).disabled).toBe(true);
    expect((r.getByRole("button", { name: "smoke" }) as HTMLButtonElement).disabled).toBe(true);
    expect((r.getByLabelText("seed") as HTMLInputElement).disabled).toBe(true);
  });
  test("a followed run whose status never arrives locks the panel only while the stream has no error", async () => {
    const r = await mount();
    const btn = () => r.getByRole("button", { name: /start run/i }) as HTMLButtonElement;
    act(() => { store.setState({ runId: "bad", status: null, error: null }); });
    expect(btn().disabled).toBe(true);
    act(() => { store.setState({ error: new Error("stream_closed") }); });
    expect(btn().disabled).toBe(false);
  });
  test("after ended Start comes back and the pills unlock", async () => {
    const r = await mount();
    act(() => runningNow());
    act(() => store.setState({ status: { ...status, state: "passed", ended_at: "2026-01-01T00:05:00Z" } }));
    expect((r.getByRole("button", { name: /start run/i }) as HTMLButtonElement).disabled).toBe(false);
    expect((within(r.getByRole("group", { name: "batch workers" })).getByRole("button", { name: "4" }) as HTMLButtonElement).disabled).toBe(false);
  });
  test("Reset is disabled while a run is not ended, enabled after", async () => {
    stackAns = { stack: "deployed", fresh: false, reasons: ["ledger_entry has 3 rows"], reset: null, current_run: null };
    const r = await mount();
    const btn = () => r.getByRole("button", { name: /reset stack/i }) as HTMLButtonElement;
    await waitFor(() => expect(btn().disabled).toBe(false));
    act(() => runningNow());
    expect(btn().disabled).toBe(true);
    act(() => store.setState({ status: { ...status, state: "stopped" } }));
    expect(btn().disabled).toBe(false);
  });
  test("Reset posts, and its progress shows from GET /stack", async () => {
    stackAns = { stack: "deployed", fresh: false, reasons: ["ledger_entry has 3 rows"], reset: null, current_run: null };
    const r = await mount();
    await waitFor(() => expect((r.getByRole("button", { name: /reset stack/i }) as HTMLButtonElement).disabled).toBe(false));
    fireEvent.click(r.getByRole("button", { name: /reset stack/i }));
    await waitFor(() => expect(api.resetStack).toHaveBeenCalled());
    expect(await r.findByText(/down -v/)).toBeTruthy();
    expect((r.getByRole("button", { name: /reset stack/i }) as HTMLButtonElement).disabled).toBe(true);
  });
});

describe("StartForm reset polling and seed", () => {
  test("a reset that GET /stack does not show yet is looked at once more after 1 s", async () => {
    stackAns = { stack: "deployed", fresh: false, reasons: ["x"], reset: null, current_run: null };
    api.resetStack = mock(async () => {});
    const r = await mount();
    await waitFor(() => expect((r.getByRole("button", { name: /reset stack/i }) as HTMLButtonElement).disabled).toBe(false));
    const before = api.stack.mock.calls.length;
    fireEvent.click(r.getByRole("button", { name: /reset stack/i }));
    await waitFor(() => expect(api.stack.mock.calls.length).toBe(before + 1));
    stackAns = { ...stackAns, reset: { state: "running", step: "down -v" }, current_run: null };
    expect(await r.findByText(/down -v/, undefined, { timeout: 2000 })).toBeTruthy();
    expect(api.stack.mock.calls.length).toBeGreaterThanOrEqual(before + 2);
  });
  test("polling goes on through a failed poll and stops when the reset is done", async () => {
    stackAns = { stack: "deployed", fresh: false, reasons: ["x"], reset: { state: "running", step: "down -v" }, current_run: null };
    let n = 0;
    api.stack = mock(async () => {
      n++;
      if (n === 2) throw new HarnessError("http_500", "HTTP 500", 500);
      if (n >= 4) return { stack: "deployed", fresh: true, reasons: [], reset: { state: "done", step: "healthy" }, current_run: null } as StackState;
      return stackAns;
    });
    const r = await mount();
    expect(await r.findByText(/reset done: healthy/)).toBeTruthy();
    const calls = api.stack.mock.calls.length;
    expect(calls).toBeGreaterThanOrEqual(4);
    await new Promise((res) => setTimeout(res, 100));
    expect(api.stack.mock.calls.length).toBe(calls);
  });
  test("polling stops on unmount", async () => {
    stackAns = { stack: "deployed", fresh: false, reasons: ["x"], reset: { state: "running", step: "down -v" }, current_run: null };
    const r = await mount();
    await waitFor(() => expect(api.stack.mock.calls.length).toBeGreaterThan(2));
    r.unmount();
    const calls = api.stack.mock.calls.length;
    await new Promise((res) => setTimeout(res, 100));
    expect(api.stack.mock.calls.length).toBe(calls);
  });
  test("a non-404 stack failure shows its text in the stack box", async () => {
    api.stack = mock(async () => { throw new HarnessError("http_500", "HTTP 500", 500); });
    const r = await mount();
    expect(await r.findByText(/stack state unavailable: HTTP 500/)).toBeTruthy();
  });
  test("an invalid seed shows a reason and disables Start; a valid one does not", async () => {
    const r = await mount();
    const start = () => r.getByRole("button", { name: /start run/i }) as HTMLButtonElement;
    for (const bad of ["-1", "1.5", "abc", "1e3", "9007199254740992"]) {
      fireEvent.change(r.getByLabelText("seed"), { target: { value: bad } });
      expect(start().disabled, bad).toBe(true);
      expect(r.getByRole("alert").textContent).toMatch(/seed must be a whole number/);
    }
    fireEvent.change(r.getByLabelText("seed"), { target: { value: "9007199254740991" } });
    expect(start().disabled).toBe(false);
    expect(r.queryByRole("alert")).toBeNull();
    expect(r.getByText(/larger u64 seeds are not supported/)).toBeTruthy();
  });
});

describe("StartForm fallback (GET /stack answers 404)", () => {
  beforeEach(() => { api.stack = mock(async () => { throw new HarnessError("http_404", "HTTP 404", 404); }); });
  test("the pills are read-only values with the ask-1 note, and the compose command shows", async () => {
    const r = await mount();
    await r.findByText(/overrides need plan 10 ask 1/);
    expect(r.queryByRole("group", { name: "batch workers" })).toBeNull();
    expect(r.getByText(/200/)).toBeTruthy();
    expect(r.getByText(/docker compose -f deploy\/stack\/compose\.yaml down -v && .*up -d/)).toBeTruthy();
    expect(r.queryByRole("button", { name: /reset stack/i })).toBeNull();
  });
  test("Start sends the profile and no overrides", async () => {
    const r = await mount();
    await r.findByText(/overrides need plan 10 ask 1/);
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]).toEqual(["smoke", undefined, undefined]);
  });
  test("a non-404 stack failure is not the fallback", async () => {
    api.stack = mock(async () => { throw new HarnessError("http_500", "HTTP 500", 500); });
    const r = await mount();
    await waitFor(() => expect(api.stack).toHaveBeenCalled());
    expect(r.queryByText(/overrides need plan 10 ask 1/)).toBeNull();
    expect(r.getByRole("group", { name: "batch workers" })).toBeTruthy();
  });
});

describe("StartForm staircase (plan 13)", () => {
  const stairProfile = (o: Partial<Profile> = {}): Profile => ({
    ...profiles[0]!, name: "staircase", accounts: 10_000, load: { staircase: DEFAULT_PLAN }, commands_per_day: 0, faults: "none", history_days: 1, ...o,
  });
  test("the staircase profile stays first and the default when another staircase profile sorts before it", async () => {
    profiles = [...profiles, stairProfile({ name: "mixed" }), stairProfile()];
    const r = await mount("staircase");
    const names = within(r.getByRole("group", { name: "profile" })).getAllByRole("button").map((b) => b.textContent);
    expect(names.slice(0, 2)).toEqual(["staircase", "mixed"]);
    expect(r.getByRole("button", { name: "staircase" }).getAttribute("aria-pressed")).toBe("true");
  });
  test("a staircase profile comes first and is the default; Start posts its plan", async () => {
    profiles = [...profiles, stairProfile()];
    const r = await mount("staircase");
    expect(within(r.getByRole("group", { name: "profile" })).getAllByRole("button")[0]!.textContent).toBe("staircase");
    expect(r.getByLabelText("staircase summary").textContent).toBe("8 steps, 500 → 4,000 TPS, 4 min 10 s, 545,000 commands");
    expect(r.queryByRole("group", { name: "commands per account per day" })).toBeNull();
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]).toEqual(["staircase", undefined, { shape: { staircase: DEFAULT_PLAN } }]);
  });
  test("a history pill posts history_per_account and shows the planned history", async () => {
    profiles = [...profiles, stairProfile({ history_days: 2 })];
    const r = await mount("staircase");
    fireEvent.click(within(r.getByRole("group", { name: "history commands per account" })).getByRole("button", { name: "50" }));
    expect(r.getByLabelText("planned history").textContent).toBe("500.0k history commands over 2 days");
    fireEvent.click(r.getByRole("button", { name: /start run/i }));
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]![2]).toEqual({ shape: { staircase: DEFAULT_PLAN }, history_per_account: 50 });
  });
  test("no history pill picked: the profile's commands per day drive each history day, and the form says so", async () => {
    profiles = [...profiles, stairProfile({ accounts: 1000, commands_per_day: 3, history_days: 33 })];
    const r = await mount("staircase");
    expect(within(r.getByRole("group", { name: "history commands per account" })).getByText("profile: 99")).toBeTruthy();
    expect(r.getByLabelText("planned history").textContent).toBe("99.0k history commands over 33 days");
  });
  test("a history day over 3,000,000 commands from the profile's own commands per day disables Start", async () => {
    profiles = [...profiles, stairProfile({ accounts: 1_000_000, commands_per_day: 5, history_days: 1 })];
    const r = await mount("staircase");
    expect(r.getByText(/history commands in a day is more than/)).toBeTruthy();
    expect((r.getByRole("button", { name: /start run/i }) as HTMLButtonElement).disabled).toBe(true);
  });
  test("no history day: the history pills are disabled and say so", async () => {
    profiles = [...profiles, stairProfile({ history_days: 0 })];
    const r = await mount("staircase");
    const g = within(r.getByRole("group", { name: "history commands per account" }));
    expect(g.getByText("no history day")).toBeTruthy();
    for (const b of g.getAllByRole("button")) expect((b as HTMLButtonElement).disabled).toBe(true);
  });
  test("an invalid step secs shows why and disables Start; the plan's edits are posted", async () => {
    profiles = [...profiles, stairProfile()];
    const r = await mount("staircase");
    const btn = () => r.getByRole("button", { name: /start run/i }) as HTMLButtonElement;
    fireEvent.change(r.getByLabelText("step secs"), { target: { value: "5" } });
    expect(r.getByText("step secs must be 20 to 600")).toBeTruthy();
    expect(btn().disabled).toBe(true);
    fireEvent.change(r.getByLabelText("step secs"), { target: { value: "20" } });
    fireEvent.change(r.getByLabelText("steps"), { target: { value: "4" } });
    expect(btn().disabled).toBe(false);
    fireEvent.click(btn());
    await waitFor(() => expect(api.start).toHaveBeenCalled());
    expect(api.start.mock.calls[0]![2]).toEqual({ shape: { staircase: { ...DEFAULT_PLAN, step_secs: 20, steps: 4 } } });
  });
  test("a profile with faults cannot take a staircase; the others offer it from the default plan", async () => {
    profiles = profiles.map((p) => (p.name === "smoke" ? { ...p, faults: "some" } : { ...p, faults: "none" }));
    const r = await mount();
    const stair = () => r.getByRole("button", { name: "staircase load" }) as HTMLButtonElement;
    expect(stair().disabled).toBe(true);
    expect(r.getByText(/the profile injects faults/)).toBeTruthy();
    fireEvent.click(r.getByRole("button", { name: "throughput" }));
    expect(stair().disabled).toBe(false);
    fireEvent.click(stair());
    expect(r.getByLabelText("staircase summary")).toBeTruthy();
    expect(r.getByRole("group", { name: "history commands per account" })).toBeTruthy();
  });
});
