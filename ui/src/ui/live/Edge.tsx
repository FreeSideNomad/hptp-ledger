export interface EdgeState { animated: boolean; durationS: number }

/** A dash pattern moves while the rate is above zero, faster as it rises (spec, "The component diagram"). */
export function edgeState(rate: number | null): EdgeState {
  const durationS = rate === null || rate <= 0
    ? 2.2
    : Math.min(2.2, Math.max(0.25, 2.6 - 0.5 * Math.log10(rate)));
  return { animated: rate !== null && rate > 0, durationS };
}

/** One edge: a soft glow under a dashed line. Decorative; the nodes carry the figures. */
export function Edge({ d, color, rate, width, height }: { d: string; color: string; rate: number | null; width: number; height: number }) {
  const { animated, durationS } = edgeState(rate);
  return (
    <svg width={width} height={height} viewBox={`0 0 ${width} ${height}`} aria-hidden="true" focusable="false">
      <path d={d} style={{ fill: "none", stroke: color, strokeOpacity: 0.16, strokeWidth: 7 }} />
      <path className={animated ? "flow" : "flow paused"} d={d}
        style={{ fill: "none", color, stroke: color, strokeWidth: 2.5, animationDuration: `${durationS.toFixed(2)}s` }} />
    </svg>
  );
}
