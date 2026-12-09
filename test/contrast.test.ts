import { expect, test } from "bun:test";
import { join } from "node:path";

const css = await Bun.file(join(import.meta.dir, "../src/ui/theme.css")).text();
const vars = Object.fromEntries([...css.matchAll(/--([\w-]+):\s*(#[0-9a-fA-F]{6})\s*;/g)].map((m) => [m[1]!, m[2]!]));

const lin = (c: number) => { const v = c / 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; };
const lum = (hex: string) => {
  const n = parseInt(hex.slice(1), 16);
  return 0.2126 * lin((n >> 16) & 255) + 0.7152 * lin((n >> 8) & 255) + 0.0722 * lin(n & 255);
};
export const contrast = (a: string, b: string) => {
  const [hi, lo] = [lum(a), lum(b)].sort((x, y) => y - x);
  return (hi! + 0.05) / (lo! + 0.05);
};

test("the contrast function matches known values", () => {
  expect(contrast("#000000", "#ffffff")).toBeCloseTo(21, 0);
  expect(contrast("#777777", "#ffffff")).toBeCloseTo(4.48, 1);
});

test("every text colour of the theme has 4.5:1 on both panel colours", () => {
  const panels = [vars["panel"]!, vars["ground"]!];
  expect(panels).toEqual(["#0b0b18", "#05050b"]);
  const texts = Object.entries(vars).filter(([k]) => k.startsWith("text-"));
  expect(texts.length).toBeGreaterThanOrEqual(6);
  for (const [name, hex] of texts) for (const p of panels) {
    expect(contrast(hex, p), `${name} ${hex} on ${p}`).toBeGreaterThanOrEqual(4.5);
  }
});

test("the control panel's own pairings have 4.5:1", () => {
  const v = (k: string) => vars[k]!;
  const pairs: Array<[string, string, string]> = [
    ["pressed pill: text-cyan on #00242a", v("text-cyan"), "#00242a"],
    ["hint: text-muted on panel", v("text-muted"), v("panel")],
    ["hint: text-muted on panel-deep (stack box, seed)", v("text-muted"), v("panel-deep")],
    ["cmd: text-cyan on panel", v("text-cyan"), v("panel")],
    ["reasons: text-amber on panel", v("text-amber"), v("panel")],
    ["notice: text-amber on panel", v("text-amber"), v("panel")],
    ["start: text-lime on #142400", v("text-lime"), "#142400"],
    ["stop: text-magenta on #2a0024", v("text-magenta"), "#2a0024"],
    ["reset: text-amber on panel-deep", v("text-amber"), v("panel-deep")],
    ["seed input: text-main on panel-deep", v("text-main"), v("panel-deep")],
    ["pill: text-main on panel", v("text-main"), v("panel")],
    ["seed error: text-magenta on panel", v("text-magenta"), v("panel")],
  ];
  for (const [name, fg, bg] of pairs) expect(contrast(fg, bg), name).toBeGreaterThanOrEqual(4.5);
});
