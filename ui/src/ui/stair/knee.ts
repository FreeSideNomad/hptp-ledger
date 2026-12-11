import type { Staircase } from "../../api/types";
import { fmt } from "../live/format";

/** A knee's reason, with "host CPU saturated" when the driver lagged at the knee too. */
export const kneeLabel = (k: NonNullable<Staircase["knee"]>): string =>
  `${k.reason}${k.host_cpu ? " · host CPU saturated" : ""}`;

/** Max sustained is a lower bound: the highest step that tracked cleanly. */
export const atLeast = (n: number): string => `≥ ${fmt(n)}/s`;
