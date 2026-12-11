import { afterEach, beforeEach, describe, expect, mock, test } from "bun:test";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import { LedgerError, type AccountDetail as Detail, type Decided, type Forecast, type Ledger, type PostBody, type PostingsPage, type Preview, type ProductAnswer } from "../src/api/ledger";
import { useAccounts } from "../src/store/accounts";
import { fixture } from "./fixtures";

const uplotCalls: Array<{ data: any[][] }> = [];
mock.module("uplot", () => ({
  default: class {
    constructor(_opts: any, data: any[][]) { uplotCalls.push({ data }); }
    setData() {}
    setSize() {}
    destroy() {}
  },
}));
const { AccountDetail } = await import("../src/ui/accounts/AccountDetail");
const { ProductView } = await import("../src/ui/accounts/ProductView");

let account: Detail, postings: PostingsPage, preview: Preview, rejected: Preview, rolls: Preview, forecast: Forecast, product: ProductAnswer;
beforeEach(async () => {
  [account, postings, preview, rejected, rolls, forecast, product] = await Promise.all([
    fixture<Detail>("ledger-account.json"), fixture<PostingsPage>("ledger-postings.json"),
    fixture<Preview>("ledger-preview-backdated.json"), fixture<Preview>("ledger-preview-rejected.json"),
    fixture<Preview>("ledger-preview-rolls.json"), fixture<Forecast>("ledger-forecast.json"), fixture<ProductAnswer>("ledger-product.json"),
  ]);
  uplotCalls.length = 0;
  sessionStorage.clear();
  useAccounts.setState({ unknown: {} });
});
afterEach(cleanup);

/** A ledger whose commits answer from `commits`, in order; it records every body sent. */
function fake(over: Partial<Record<keyof Ledger, unknown>> = {}, commits: Array<Decided | Error> = []) {
  const previews: PostBody[] = [], posts: PostBody[] = [];
  let reads = 0;
  const ledger = {
    account: async () => { reads++; return account; },
    postings: async () => postings,
    product: async () => product,
    preview: async (_id: number, _k: string, b: PostBody) => { previews.push(b); return preview; },
    post: async (_id: number, _k: string, b: PostBody) => {
      posts.push(b);
      const c = commits.shift();
      if (c instanceof Error) throw c;
      return c;
    },
    forecast: async () => forecast,
    ...over,
  } as unknown as Ledger;
  return { ledger, previews, posts, reads: () => reads };
}

const accepted: Decided = { kind: "decided", status: 200, body: { txn_id: "x", status: "accepted", booking_date: "2027-01-08", value_date: "2027-01-06", version: 9 } };

async function show(ledger: Ledger) {
  await act(async () => { render(<AccountDetail ledger={ledger} id={account.id} back={() => {}} />); });
}
const fill = (amount: string) => fireEvent.change(screen.getByLabelText("Amount"), { target: { value: amount } });

describe("the account detail", () => {
  test("the header, positions, value-dated days, tonight and the postings show the account's own data", async () => {
    await show(fake().ledger);
    expect(screen.getByText(`#${account.id}`)).toBeTruthy();
    const positions = screen.getByRole("region", { name: "Positions" });
    for (const p of account.state.positions) expect(within(positions).getByText(p.name)).toBeTruthy();
    const days = screen.getByRole("region", { name: "Value-dated positions" });
    expect(within(days).getAllByRole("row").length).toBe(account.state.days.length + 1);
    const list = screen.getByRole("region", { name: "Account postings" });
    expect(within(list).getAllByRole("row").length).toBe(postings.postings.length + 1);
    expect(within(list).getAllByText("adjustment", { exact: false }).length).toBeGreaterThan(0);
  });

  test("a back-dated preview shows the outcome, the adjustments and before and after with changed cells; Cancel drops it", async () => {
    const f = fake();
    await show(f.ledger);
    fill("25.00");
    await act(async () => { fireEvent.click(screen.getByText("Preview")); });
    const p = screen.getByLabelText("Preview");
    expect(within(p).getByText(/Preview: accepted/)).toBeTruthy();
    expect(p.querySelectorAll(".acc-changed").length).toBeGreaterThan(0);
    expect(within(p).getAllByText("adjustment", { exact: false }).length).toBeGreaterThan(0);
    await act(async () => { fireEvent.click(screen.getByText("Cancel")); });
    expect(screen.queryByLabelText("Preview")).toBeNull();
  });

  test("a preview that rolls names the days; a rejected one gives its reason", async () => {
    await show(fake({ preview: async () => rolls }).ledger);
    fill("1.00");
    await act(async () => { fireEvent.click(screen.getByText("Preview")); });
    expect(screen.getByText(/The account is not rolled: the command closes/)).toBeTruthy();
    cleanup();
    await show(fake({ preview: async () => rejected }).ledger);
    fill("1000000.00");
    await act(async () => { fireEvent.click(screen.getByText("Preview")); });
    expect(screen.getByText(/Preview: rejected: insufficient_funds/)).toBeTruthy();
  });

  test("txn_id: preview and commit send the same; an edit or a decided commit makes a new one", async () => {
    const f = fake({}, [accepted, accepted]);
    await show(f.ledger);
    fill("25.00");
    await act(async () => { fireEvent.click(screen.getByText("Preview")); });
    await act(async () => { fireEvent.click(screen.getByText("Commit")); });
    expect(f.posts[0]!.txn_id).toBe(f.previews[0]!.txn_id);
    expect(screen.getByText(/Committed: accepted/)).toBeTruthy();
    expect(f.reads()).toBeGreaterThan(1); // the detail was read again
    // a decided commit renews it
    await act(async () => { fireEvent.click(screen.getByText("Commit without preview")); });
    expect(f.posts[1]!.txn_id).not.toBe(f.posts[0]!.txn_id);
    // an edit renews it
    fill("26.00");
    await act(async () => { fireEvent.click(screen.getByText("Preview")); });
    expect(f.previews[1]!.txn_id).not.toBe(f.posts[1]!.txn_id);
    expect(f.previews[1]!.amount).toBe("26.00");
  });

  test("an unknown outcome keeps its txn_id: across a retry, an edit and back, leaving the account, and a reload", async () => {
    const unknown = () => new LedgerError("the deadline passed", 503, ["the deadline passed"], "unknown", true);
    const f = fake({}, [unknown(), unknown(), unknown(), accepted, accepted]);
    await show(f.ledger);
    fill("100.00");
    await act(async () => { fireEvent.click(screen.getByText("Commit without preview")); });
    const t1 = f.posts[0]!.txn_id;
    expect(screen.getByText(/unknown outcome: Commit sends the same command again/)).toBeTruthy();
    // a retry
    await act(async () => { fireEvent.click(screen.getByText("Commit without preview")); });
    expect(f.posts[1]!.txn_id).toBe(t1);
    // an edit away and back to the same values
    fill("1000.00");
    expect(screen.queryByText(/unknown outcome/)).toBeNull();
    fill("100.00");
    await act(async () => { fireEvent.click(screen.getByText("Commit without preview")); });
    expect(f.posts[2]!.txn_id).toBe(t1);
    // leaving the account and coming back (the panel remounts): the form is restored
    cleanup();
    await show(f.ledger);
    expect((screen.getByLabelText("Amount") as HTMLInputElement).value).toBe("100.00");
    // a reload: the store reads sessionStorage again
    cleanup();
    useAccounts.setState({ unknown: JSON.parse(sessionStorage.getItem("hptp-unknown-commits")!) });
    await show(f.ledger);
    await act(async () => { fireEvent.click(screen.getByText("Commit without preview")); });
    expect(f.posts[3]!.txn_id).toBe(t1);
    // decided: forgotten, and the next command is new
    expect(useAccounts.getState().unknown[account.id]).toBeUndefined();
    await act(async () => { fireEvent.click(screen.getByText("Commit without preview")); });
    expect(f.posts[4]!.txn_id).not.toBe(t1);
  });

  test("the form is locked while a request is out, so an answer always matches the form", async () => {
    let answer!: (p: Preview) => void;
    const f = fake({ preview: () => new Promise<Preview>((r) => { answer = r; }) });
    await show(f.ledger);
    fill("100.00");
    await act(async () => { fireEvent.click(screen.getByText("Preview")); });
    for (const l of ["Kind", "Amount", "Value date"]) expect((screen.getByLabelText(l) as HTMLInputElement).disabled).toBe(true);
    await act(async () => { answer(preview); });
    expect((screen.getByLabelText("Amount") as HTMLInputElement).disabled).toBe(false);
  });

  test("the value date defaults to the business date and is bounded by the earliest value date", async () => {
    await show(fake().ledger);
    const d = screen.getByLabelText("Value date") as HTMLInputElement;
    expect([d.value, d.min, d.max]).toEqual([account.business_date, account.earliest_value_date, account.business_date]);
  });

  test("the forecast draws the balance by day and tabulates each day", async () => {
    await show(fake().ledger);
    await act(async () => { fireEvent.click(screen.getByText("Forecast")); });
    const t = screen.getByRole("table", { name: "Forecast by day" });
    expect(within(t).getAllByRole("row").length).toBe(forecast.days.length + 1);
    const drawn = uplotCalls.at(-1)!.data;
    expect(drawn[0]!.length).toBe(forecast.days.length);
    expect(drawn[1]!.at(-1)).toBe(Number(forecast.days.at(-1)!.positions.find((p) => p.name === "balance")!.amount));
  });

  test("a refused forecast shows the ledger's reason", async () => {
    await show(fake({ forecast: async () => { throw new LedgerError("the account's day-end failed", 409, ["the account's day-end failed"]); } }).ledger);
    await act(async () => { fireEvent.click(screen.getByText("Forecast")); });
    expect(screen.getByRole("alert").textContent).toContain("day-end failed");
  });
});

describe("the account type", () => {
  test("every section of the deployed product, read only", async () => {
    await act(async () => { render(<ProductView ledger={fake().ledger} />); });
    for (const name of ["Positions", "Rates", "Limits", "Transaction types", "Schedules"]) {
      expect(screen.getByRole("region", { name })).toBeTruthy();
    }
    const types = screen.getByRole("region", { name: "Transaction types" });
    expect(within(types).getAllByRole("row").length).toBe((product.product.transaction_types as unknown[]).length + 1);
    expect(screen.getByText(String(product.product.max_back_value_days))).toBeTruthy();
    expect(screen.queryByRole("textbox")).toBeNull();
  });

  test("a key it does not know is shown raw", async () => {
    const odd = { ...product, product: { ...product.product, overdraft: { limit: "100" } } };
    await act(async () => { render(<ProductView ledger={fake({ product: async () => odd }).ledger} />); });
    expect(screen.getByRole("region", { name: "Other keys" }).textContent).toContain("overdraft");
  });
});
