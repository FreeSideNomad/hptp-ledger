import { describe, expect, test } from "bun:test";
import { DEFAULT_PLAN, dur, historyCommands, historyErrors, offeredAt, planErrors, summary, total } from "../src/stair/plan";

describe("the stair plan", () => {
  test("the default plan: 545,000 commands over 4 min 10 s", () => {
    expect(total(DEFAULT_PLAN)).toBe(545_000);
    expect(summary(DEFAULT_PLAN)).toBe("8 steps, 500 → 4,000 TPS, 4 min 10 s, 545,000 commands");
    expect(dur(45)).toBe("45 s");
    expect(dur(7500)).toBe("2 h 5 min");
  });
  test("each rule is reported, as stair.rs refuses it", () => {
    const p = DEFAULT_PLAN;
    expect(planErrors(p)).toEqual([]);
    expect(planErrors({ ...p, steps: 0 })).toEqual(["steps must be 1 to 50"]);
    expect(planErrors({ ...p, steps: 51 })).toEqual(["steps must be 1 to 50"]);
    expect(planErrors({ ...p, step_secs: 19 })).toEqual(["step secs must be 20 to 600"]);
    expect(planErrors({ ...p, warmup_secs: 601 })).toEqual(["warm-up secs must be 0 to 600"]);
    expect(planErrors({ ...p, start: 0 })).toEqual(["start must be above 0"]);
    expect(planErrors({ ...p, step: -1 })).toEqual(["step must be above 0"]);
    expect(planErrors({ ...p, start: 5, step_secs: 20 })[0]).toContain("200 commands");
    expect(planErrors({ ...p, steps: 50, step_secs: 600 })[0]).toContain("more than 3.00M in a day");
    // 545,000 over 10 accounts is 54,500 each
    expect(planErrors(p, 10)[0]).toContain("per account");
    expect(planErrors(p, 1000)).toEqual([]);
  });
  test("the offered rate over time: before, warm-up, steps, after", () => {
    const p = { ...DEFAULT_PLAN, steps: 2 }; // 10 s warm-up, 2 × 30 s
    const start = 1_000_000;
    expect(offeredAt(p, start, 999)).toBeNull();
    expect(offeredAt(p, start, 1000)).toBe(500);
    expect(offeredAt(p, start, 1010)).toBe(500);
    expect(offeredAt(p, start, 1040)).toBe(1000);
    expect(offeredAt(p, start, 1100)).toBe(1000);
  });
  test("history: the planned commands and the day limit", () => {
    expect(historyCommands(10_000, 50, 1)).toBe(500_000);
    expect(historyCommands(10_000, 50, 2)).toBe(500_000);
    expect(historyCommands(10_000, 5, 2)).toBe(60_000); // ceil(5/2) = 3 a day
    expect(historyCommands(10_000, 0, 1)).toBe(0);
    expect(historyErrors(10_000, 50, 0)).toEqual(["this profile has no history day"]);
    expect(historyErrors(100_000, 50, 1)[0]).toContain("more than 3.00M");
    expect(historyErrors(10_000, 200, 1)).toEqual([]);
  });
});
