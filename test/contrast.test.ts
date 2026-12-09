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
