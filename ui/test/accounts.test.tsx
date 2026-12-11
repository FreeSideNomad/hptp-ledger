import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { act, cleanup, fireEvent, render, screen, within } from "@testing-library/react";
import type { AccountItem, AccountPage, Ledger, ListQuery, ProductAnswer } from "../src/api/ledger";
import { useAccounts } from "../src/store/accounts";
import { AccountList } from "../src/ui/accounts/AccountList";
import { accountInUrl } from "../src/ui/accounts/Accounts";
import { fixture } from "./fixtures";

const item = (id: number, failed = false): AccountItem => ({
  id, transit_id: 1, product: "everyday_savings", product_version: 2, opened_on: "2027-01-01", open_day: "2027-01-05",
  day_end_failed: failed ? "2027-01-04" : null, version: 3, balance: { name: "balance", amount: `${id}.00` },
});

/** A query API over `ids` (every 7th flagged) that answers as the bounded scan does, `scan` ids
 *  a request. */
function fakeLedger(ids: number[], scan: number, product: ProductAnswer) {
  const asked: ListQuery[] = [];
  const accounts = async (q: ListQuery = {}): Promise<AccountPage> => {
    asked.push(q);
    const start = q.after ?? (q.from ?? 1) - 1;
    const window = ids.filter((i) => i > start).slice(0, scan);
    const match = window.filter((i) => q.status === undefined || (q.status === "day_end_failed") === (i % 7 === 0));
    const limit = q.limit ?? 20;
    const page = match.slice(0, limit);
    const next = match.length > limit ? page.at(-1)! : window.length === scan ? window.at(-1)! : null;
    return { accounts: page.map((i) => item(i, i % 7 === 0)), next, scanned_to: window.at(-1) ?? null, estimate: ids.length };
  };
  return { asked, ledger: { accounts, product: async () => product } as unknown as Ledger };
}

let product: ProductAnswer;
beforeEach(async () => {
  product = await fixture<ProductAnswer>("ledger-product.json");
  useAccounts.setState({ filters: {}, cursors: [undefined] });
});
afterEach(cleanup);

const rows = () => screen.getAllByRole("row").slice(1).map((r) => within(r).queryAllByRole("cell")[0]?.textContent);

describe("the account list", () => {
  test("Next and Prev walk the pages in order; the last page has no Next", async () => {
    const { ledger } = fakeLedger(Array.from({ length: 45 }, (_, i) => i + 1), 1000, product);
    await act(async () => { render(<AccountList ledger={ledger} open={() => {}} />); });
    expect(rows()).toEqual(Array.from({ length: 20 }, (_, i) => String(i + 1)));
    expect(screen.getByText("about 45 accounts")).toBeTruthy();
    await act(async () => { fireEvent.click(screen.getByText("Next")); });
    expect(rows()[0]).toBe("21");
    await act(async () => { fireEvent.click(screen.getByText("Next")); });
    expect(rows()).toEqual(["41", "42", "43", "44", "45"]);
    expect((screen.getByText("Next") as HTMLButtonElement).disabled).toBe(true);
    await act(async () => { fireEvent.click(screen.getByText("Prev")); });
    expect(rows()[0]).toBe("21");
  });

  test("a filter that matches nothing in a stretch shows an empty page whose Next searches further", async () => {
    const { ledger, asked } = fakeLedger(Array.from({ length: 300 }, (_, i) => i + 1), 5, product);
    await act(async () => { render(<AccountList ledger={ledger} open={() => {}} />); });
    await act(async () => { fireEvent.change(screen.getByLabelText("Status"), { target: { value: "day_end_failed" } }); });
    // ids 1–5: none flagged
    expect(screen.getByText(/No matching account in this stretch: Next searches further/)).toBeTruthy();
    expect(screen.getByText("searched to #5")).toBeTruthy();
    await act(async () => { fireEvent.click(screen.getByText("Next")); });
    expect(rows()).toEqual(["7"]);
    expect(asked.at(-1)).toEqual({ after: 5, from: undefined, version: undefined, status: "day_end_failed", limit: 20 });
  });

  test("From number jumps; the type select offers the deployed version; a row opens its account", async () => {
    const opened: number[] = [];
    const { ledger, asked } = fakeLedger(Array.from({ length: 100 }, (_, i) => i + 1), 1000, product);
    await act(async () => { render(<AccountList ledger={ledger} open={(id) => opened.push(id)} />); });
    fireEvent.change(screen.getByLabelText("From number"), { target: { value: "60" } });
    await act(async () => { fireEvent.click(screen.getByText("Go")); });
    expect(rows()[0]).toBe("60");
    expect(asked.at(-1)?.from).toBe(60);
    const options = within(screen.getByLabelText("Type")).getAllByRole("option").map((o) => o.textContent);
    expect(options).toEqual(["any", `version ${product.product.version}`]);
    await act(async () => { fireEvent.change(screen.getByLabelText("Type"), { target: { value: String(product.product.version) } }); });
    expect(asked.at(-1)?.version).toBe(product.product.version);
    fireEvent.click(screen.getByText("61"));
    expect(opened).toEqual([61]);
  });

  test("the place is kept in the store across a visit to an account", async () => {
    const { ledger } = fakeLedger(Array.from({ length: 45 }, (_, i) => i + 1), 1000, product);
    const view = await act(async () => render(<AccountList ledger={ledger} open={() => {}} />));
    await act(async () => { fireEvent.click(screen.getByText("Next")); });
    view.unmount();
    await act(async () => { render(<AccountList ledger={ledger} open={() => {}} />); });
    expect(rows()[0]).toBe("21");
  });

  test("an error answer is shown in the panel", async () => {
    const ledger = { accounts: async () => { throw new Error("the ledger at x did not answer"); }, product: async () => product } as unknown as Ledger;
    await act(async () => { render(<AccountList ledger={ledger} open={() => {}} />); });
    expect(screen.getByRole("alert").textContent).toContain("did not answer");
  });

  test("?account= names an account", () => {
    expect(accountInUrl("?account=42")).toBe(42);
    expect(accountInUrl("?run=x")).toBeNull();
    expect(accountInUrl("?account=abc")).toBeNull();
  });
});
