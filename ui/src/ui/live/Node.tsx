import type { CSSProperties, ReactNode } from "react";
import { DASH } from "./format";

export interface Box { x: number; y: number; w: number; h: number }

/** A diagram node: a labelled region at fixed coordinates. `off` marks Prometheus-fed figures as missing. */
export function Node({ name, title, sub, box, color, off, glow, borderColor, children }: {
  name: string; title: string; sub?: ReactNode; box: Box; color: string; off?: boolean; glow?: boolean;
  borderColor?: string; children?: ReactNode;
}) {
  const style: CSSProperties = {
    left: box.x, top: box.y, width: box.w, height: box.h,
    ...(glow ? { borderColor: color, boxShadow: `0 0 14px ${color}33` } : {}),
    ...(borderColor ? { borderColor } : {}),
  };
  return (
    <section className="node" aria-label={name} style={style}>
      <div className="nt" style={{ color }}>{title}</div>
      {sub === undefined ? null : <div className="nn">{sub}</div>}
      {children}
      {off ? <div className="off">metrics off</div> : null}
    </section>
  );
}

export function Row({ k, v, color, bold }: { k: string; v: ReactNode; color?: string; bold?: boolean }) {
  return (
    <div className="row">
      <span className="k">{k}</span>
      <span style={{ ...(color ? { color } : {}), ...(bold ? { fontWeight: 700 } : {}) }}>{v ?? DASH}</span>
    </div>
  );
}
