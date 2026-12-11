// The staircase plan's arithmetic and rules, as the harness's stair.rs has them (plan 13 spec,
// §1.1): the form checks a plan before it is sent, and the charts draw the offered rate. The
// harness stays the authority (`bad_override`).
import type { StairPlan } from "../api/types";
import { fmt } from "../ui/live/format";

/** The most commands one day may carry (stair.rs `MAX_DAY_COMMANDS`). */
export const MAX_DAY_COMMANDS = 3_000_000;
/** The fewest commands a step may carry (stair.rs `MIN_STEP_COMMANDS`). */
export const MIN_STEP_COMMANDS = 200;
/** The most stair or history commands per account. */
export const MAX_PER_ACCOUNT = 10_000;

/** `staircase.toml`'s plan: the form's default. */
export const DEFAULT_PLAN: StairPlan = { start: 500, step: 500, steps: 8, step_secs: 30, warmup_secs: 10, history_c: 256 };

export const rate = (p: StairPlan, i: number): number => p.start + i * p.step;
export const lastRate = (p: StairPlan): number => rate(p, Math.max(0, p.steps - 1));
export const total = (p: StairPlan): number =>
  Math.round(p.warmup_secs * p.start) + Array.from({ length: p.steps }, (_, i) => Math.round(rate(p, i) * p.step_secs)).reduce((a, b) => a + b, 0);
export const durationS = (p: StairPlan): number => p.warmup_secs + p.steps * p.step_secs;

/** "4 min 10 s", "45 s", "2 h 5 min". */
export function dur(s: number): string {
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), r = Math.round(s % 60);
  if (h > 0) return `${h} h ${m} min`;
  if (m > 0) return r > 0 ? `${m} min ${r} s` : `${m} min`;
  return `${r} s`;
}

/** Whole numbers with thousands separators, never abbreviated. */
export const whole_ = (n: number): string => Math.round(n).toLocaleString("en-US");
export const summary = (p: StairPlan): string =>
  `${p.steps} ${p.steps === 1 ? "step" : "steps"}, ${whole_(p.start)} → ${whole_(lastRate(p))} TPS, ${dur(durationS(p))}, ${whole_(total(p))} commands`;

const whole = (n: number) => Number.isInteger(n);

/** Why the harness would refuse the plan (one sentence per rule broken); `eligible`, the accounts
 *  the stair is spread over, adds the per-account rule. */
export function planErrors(p: StairPlan, eligible?: number): string[] {
  const e: string[] = [];
  if (!(Number.isFinite(p.start) && p.start > 0)) e.push("start must be above 0");
  if (!(Number.isFinite(p.step) && p.step > 0)) e.push("step must be above 0");
  if (!(whole(p.steps) && p.steps >= 1 && p.steps <= 50)) e.push("steps must be 1 to 50");
  if (!(whole(p.step_secs) && p.step_secs >= 20 && p.step_secs <= 600)) e.push("step secs must be 20 to 600");
  if (!(whole(p.warmup_secs) && p.warmup_secs >= 0 && p.warmup_secs <= 600)) e.push("warm-up secs must be 0 to 600");
  if (!(whole(p.history_c) && p.history_c >= 1)) e.push("history concurrency must be 1 at least");
  if (e.length > 0) return e;
  if (p.start * p.step_secs < MIN_STEP_COMMANDS) e.push(`each step needs ${MIN_STEP_COMMANDS} commands at least: raise start or step secs`);
  const t = total(p);
  if (t > MAX_DAY_COMMANDS) e.push(`${fmt(t)} commands is more than ${fmt(MAX_DAY_COMMANDS)} in a day`);
  if (eligible !== undefined && eligible > 0 && Math.ceil(t / eligible) > MAX_PER_ACCOUNT)
    e.push(`${fmt(Math.ceil(t / eligible))} commands per account is more than ${fmt(MAX_PER_ACCOUNT)}: add accounts`);
  return e;
}

/** The offered rate at Unix second `tS` of a stair started at `startMs`: null before it, the
 *  warm-up's (start) during it, then each step's, and the last rate after the last step. */
export function offeredAt(p: StairPlan, startMs: number, tS: number): number | null {
  const off = tS * 1000 - startMs;
  if (off < 0) return null;
  const w = p.warmup_secs * 1000;
  if (off < w) return p.start;
  const i = Math.floor((off - w) / (p.step_secs * 1000));
  return rate(p, Math.min(i, p.steps - 1));
}

/** The planned history commands of a staircase run: accounts × the per-day commands × days. */
export function historyCommands(accounts: number, perAccount: number, historyDays: number): number {
  if (historyDays <= 0 || perAccount <= 0) return 0;
  return accounts * Math.ceil(perAccount / historyDays) * historyDays;
}

/** Why a history choice would be refused: no history day, or a history day over the day limit. */
export function historyErrors(accounts: number, perAccount: number, historyDays: number): string[] {
  if (perAccount <= 0) return [];
  if (historyDays <= 0) return ["this profile has no history day"];
  if (perAccount > MAX_PER_ACCOUNT) return [`history is at most ${fmt(MAX_PER_ACCOUNT)} per account`];
  const day = accounts * Math.ceil(perAccount / historyDays);
  return day > MAX_DAY_COMMANDS ? [`${fmt(day)} history commands in a day is more than ${fmt(MAX_DAY_COMMANDS)}`] : [];
}
