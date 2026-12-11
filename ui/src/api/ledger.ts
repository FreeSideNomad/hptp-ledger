// The account pages' client: the ledger's query API (`/ledger`, read only) and its command API
// (`/ledger-commands`, the postings). Account UI spec, D1–D9.
//
// Money stays a decimal string from end to end: the UI shows what it receives and does no
// arithmetic on it.

export type FetchFn = (url: string, init?: RequestInit) => Promise<Response>;

/** A date, `YYYY-MM-DD`. */
export type Day = string;

export interface Position { name: string; amount: string }

export interface PostingView {
  sequence: number;
  transaction_type: string;
  value_date: Day;
  amount: string;
  system_generated: boolean;
  parent: number | null;
  adjustment: boolean;
  positions_after: Position[];
}

export interface PendingView { day: Day; postings: PostingView[]; positions: Position[] }
export interface DayPositions { day: Day; positions: Position[] }
export interface StateView { open_day: Day; positions: Position[]; days: DayPositions[]; pending: PendingView | null }
export interface ClosedDay { day: Day; postings: PostingView[]; positions: Position[] }

export interface AccountItem {
  id: number;
  transit_id: number;
  product: string;
  product_version: number;
  opened_on: Day;
  open_day: Day;
  day_end_failed: Day | null;
  version: number;
  balance: Position | null;
}

export interface AccountPage { accounts: AccountItem[]; next: number | null; scanned_to: number | null; estimate: number | null }

export interface AccountDetail {
  id: number;
  transit_id: number;
  time_zone: string;
  product: string;
  product_version: number;
  matches: boolean;
  opened_on: Day;
  open_day: Day;
  day_end_failed: Day | null;
  version: number;
  business_date: Day;
  earliest_value_date: Day;
  state: StateView;
}

export interface Entry extends PostingView { booking_date: Day; txn_id: string | null }
export interface PostingsPage { postings: Entry[]; next: number | null }

/** A stored outcome (`command_outcome`). */
export type Outcome =
  | { status: "accepted"; booking_date: Day; value_date: Day; version: number }
  | { status: "rejected"; reason: string; rule: string; version: number }
  | { status: "under_repair"; day: Day };

export type PreviewOutcome =
  | { status: "accepted"; booking_date: Day; value_date: Day }
  | { status: "rejected"; reason: string; rule: string }
  | { status: "under_repair"; day: Day }
  | { status: "already_decided"; outcome: Outcome };

export interface Preview {
  outcome: PreviewOutcome;
  as_of: number | null;
  business_date: Day | null;
  rolled: ClosedDay[];
  postings: PostingView[];
  before: StateView | null;
  after: StateView | null;
}

export interface Forecast {
  account_id: number;
  from: Day;
  to: Day;
  days: ClosedDay[];
  failed: { day: Day; reason: string } | null;
}

export interface ProductAnswer {
  /** The engine's `AccountType`, as it serialises it. */
  product: Record<string, unknown> & { name: string; version: number };
  fingerprint: string;
  request_window_days: number;
  forecast_max_days: number;
}

export type Kind = "deposit" | "withdrawal";

export interface PostBody { txn_id: string; amount: string; value_date: Day }

/** A commit's decided answer (`200`, `422`, or `503` under repair): an outcome, not an error. */
export interface Decided {
  kind: "decided";
  status: number;
  body:
    | { txn_id: string; status: "accepted"; booking_date: Day; value_date: Day; version: number }
    | { txn_id: string; status: "rejected"; reason: string; rule: string; version: number }
    | { txn_id: string; status: "account_under_repair"; day: Day };
}

/** An error answer: the ledger's `{problems}`, a proxy's `{error, message}`, or else the text.
 *  `retry` when the outcome is unknown and the same txn_id should be sent again. */
export class LedgerError extends Error {
  constructor(
    message: string,
    public readonly status: number,
    public readonly problems: string[] = [],
    public readonly error?: string,
    public readonly retry = false,
  ) {
    super(message);
    this.name = "LedgerError";
  }
}

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const isStr = (v: unknown): v is string => typeof v === "string";
const isNum = (v: unknown): v is number => typeof v === "number";
const isArr = <T>(v: unknown, g: (x: unknown) => x is T): v is T[] => Array.isArray(v) && v.every(g);
const opt = <T>(v: unknown, g: (x: unknown) => x is T): boolean => v === null || g(v);

export const isPosition = (v: unknown): v is Position => isObj(v) && isStr(v.name) && isStr(v.amount);
export const isPosting = (v: unknown): v is PostingView =>
  isObj(v) && isNum(v.sequence) && isStr(v.transaction_type) && isStr(v.value_date) && isStr(v.amount) &&
  typeof v.system_generated === "boolean" && opt(v.parent, isNum) && typeof v.adjustment === "boolean" &&
  isArr(v.positions_after, isPosition);
const isPending = (v: unknown): v is PendingView =>
  isObj(v) && isStr(v.day) && isArr(v.postings, isPosting) && isArr(v.positions, isPosition);
const isDayPositions = (v: unknown): v is DayPositions => isObj(v) && isStr(v.day) && isArr(v.positions, isPosition);
export const isState = (v: unknown): v is StateView =>
  isObj(v) && isStr(v.open_day) && isArr(v.positions, isPosition) && isArr(v.days, isDayPositions) && opt(v.pending, isPending);
const isClosedDay = (v: unknown): v is ClosedDay =>
  isObj(v) && isStr(v.day) && isArr(v.postings, isPosting) && isArr(v.positions, isPosition);
const isItem = (v: unknown): v is AccountItem =>
  isObj(v) && isNum(v.id) && isNum(v.transit_id) && isStr(v.product) && isNum(v.product_version) &&
  isStr(v.opened_on) && isStr(v.open_day) && opt(v.day_end_failed, isStr) && isNum(v.version) && opt(v.balance, isPosition);
export const isAccountPage = (v: unknown): v is AccountPage =>
  isObj(v) && isArr(v.accounts, isItem) && opt(v.next, isNum) && opt(v.scanned_to, isNum) && opt(v.estimate, isNum);
export const isDetail = (v: unknown): v is AccountDetail =>
  isObj(v) && isNum(v.id) && isNum(v.transit_id) && isStr(v.time_zone) && isStr(v.product) && isNum(v.product_version) &&
  typeof v.matches === "boolean" && isStr(v.opened_on) && isStr(v.open_day) && opt(v.day_end_failed, isStr) &&
  isNum(v.version) && isStr(v.business_date) && isStr(v.earliest_value_date) && isState(v.state);
const isEntry = (v: unknown): v is Entry => isPosting(v) && isObj(v) && isStr(v.booking_date) && opt(v.txn_id, isStr);
export const isPostingsPage = (v: unknown): v is PostingsPage => isObj(v) && isArr(v.postings, isEntry) && opt(v.next, isNum);
const isOutcome = (v: unknown): v is Outcome =>
  isObj(v) && ((v.status === "accepted" && isStr(v.booking_date) && isStr(v.value_date)) ||
    (v.status === "rejected" && isStr(v.reason) && isStr(v.rule)) || (v.status === "under_repair" && isStr(v.day)));
const isPreviewOutcome = (v: unknown): v is PreviewOutcome =>
  isObj(v) && (v.status === "already_decided" ? isOutcome(v.outcome) : isOutcome({ ...v, version: 0 }));
export const isPreview = (v: unknown): v is Preview =>
  isObj(v) && isPreviewOutcome(v.outcome) && opt(v.as_of, isNum) && opt(v.business_date, isStr) &&
  isArr(v.rolled, isClosedDay) && isArr(v.postings, isPosting) && opt(v.before, isState) && opt(v.after, isState);
export const isForecast = (v: unknown): v is Forecast =>
  isObj(v) && isNum(v.account_id) && isStr(v.from) && isStr(v.to) && isArr(v.days, isClosedDay) &&
  (v.failed === null || (isObj(v.failed) && isStr(v.failed.day) && isStr(v.failed.reason)));
export const isProduct = (v: unknown): v is ProductAnswer =>
  isObj(v) && isObj(v.product) && isStr(v.product.name) && isNum(v.product.version) && isStr(v.fingerprint) &&
  isNum(v.request_window_days) && isNum(v.forecast_max_days);
const isDecidedBody = (v: unknown): v is Decided["body"] =>
  isObj(v) && isStr(v.txn_id) && ((v.status === "accepted" && isStr(v.booking_date) && isStr(v.value_date) && isNum(v.version)) ||
    (v.status === "rejected" && isStr(v.reason) && isStr(v.rule) && isNum(v.version)) ||
    (v.status === "account_under_repair" && isStr(v.day)));

/** The error of a non-2xx answer, from whichever of the three shapes it has. */
export function errorOf(status: number, text: string): LedgerError {
  let j: unknown;
  try { j = JSON.parse(text); } catch { /* not JSON */ }
  // the command API's `unknown` (503 with a Retry-After of 1, or 500): send the same txn_id again
  const retry = isObj(j) && j.status === "unknown";
  if (isObj(j) && isArr(j.problems, isStr) && j.problems.length > 0) {
    return new LedgerError(j.problems.join("; "), status, j.problems, isStr(j.status) ? j.status : undefined, retry);
  }
  if (isObj(j) && isStr(j.error) && isStr(j.message)) return new LedgerError(j.message, status, [], j.error, status === 502);
  return new LedgerError(text.trim() || `HTTP ${status}`, status, [], "http_" + status, status === 502 || status >= 500);
}

export interface ListQuery { after?: number; from?: number; version?: number; status?: "ok" | "day_end_failed"; limit?: number }

/** `base`: the query API's path ("/ledger" in the browser); `commandsBase`: the command API's. */
export function createLedger(base = "/ledger", commandsBase = "/ledger-commands", fetchImpl: FetchFn = (u, i) => fetch(u, i)) {
  async function call<T>(method: string, url: string, guard: (v: unknown) => v is T, body?: unknown): Promise<T> {
    const res = await fetchImpl(url, {
      method,
      headers: body === undefined ? undefined : { "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    if (!res.ok) throw errorOf(res.status, text);
    let json: unknown;
    try { json = JSON.parse(text); } catch { json = undefined; }
    if (!guard(json)) throw new LedgerError(`${method} ${url}: unexpected answer`, res.status, [], "bad_response");
    return json;
  }
  const qs = (q: Record<string, string | number | undefined>) => {
    const p = new URLSearchParams();
    for (const [k, v] of Object.entries(q)) if (v !== undefined) p.set(k, String(v));
    const s = p.toString();
    return s ? "?" + s : "";
  };
  const path = (kind: Kind) => (kind === "deposit" ? "deposits" : "withdrawals");

  return {
    accounts: (q: ListQuery = {}): Promise<AccountPage> => call("GET", `${base}/accounts${qs({ ...q })}`, isAccountPage),
    account: (id: number): Promise<AccountDetail> => call("GET", `${base}/accounts/${id}`, isDetail),
    postings: (id: number, before?: number, limit?: number): Promise<PostingsPage> =>
      call("GET", `${base}/accounts/${id}/postings${qs({ before, limit })}`, isPostingsPage),
    preview: (id: number, kind: Kind, body: PostBody): Promise<Preview> =>
      call("POST", `${base}/accounts/${id}/${path(kind)}/preview`, isPreview, body),
    forecast: (id: number, to: Day): Promise<Forecast> => call("GET", `${base}/accounts/${id}/forecast${qs({ to })}`, isForecast),
    product: (): Promise<ProductAnswer> => call("GET", `${base}/product`, isProduct),

    /** The commit: the command API's own posting. `200`, `422` and `503`-under-repair are
     *  decided outcomes; anything else throws (`retry` set when the outcome is unknown). */
    async post(id: number, kind: Kind, body: PostBody): Promise<Decided> {
      const url = `${commandsBase}/accounts/${id}/${path(kind)}`;
      let res: Response;
      try {
        res = await fetchImpl(url, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
      } catch (e) {
        throw new LedgerError(`the ledger did not answer: ${(e as Error).message}`, 0, [], "network", true);
      }
      const text = await res.text();
      let json: unknown;
      try { json = JSON.parse(text); } catch { json = undefined; }
      if ((res.status === 200 || res.status === 422 || res.status === 503) && isDecidedBody(json)) {
        return { kind: "decided", status: res.status, body: json };
      }
      throw errorOf(res.status, text);
    },
  };
}

export type Ledger = ReturnType<typeof createLedger>;
