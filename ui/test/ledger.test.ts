import { describe, expect, test } from "bun:test";
import {
  createLedger, errorOf, isAccountPage, isDetail, isForecast, isPostingsPage, isPreview, isProduct, LedgerError,
} from "../src/api/ledger";
import { fixture } from "./fixtures";

type Call = { url: string; init?: RequestInit };
const stub = (answers: Record<string, () => Response>) => {
  const calls: Call[] = [];
  const f = async (url: string, init?: RequestInit) => {
    calls.push({ url, init });
    const key = Object.keys(answers).find((k) => url.startsWith(k));
    if (!key) throw new TypeError("fetch failed");
    return answers[key]!();
  };
  return { calls, f };
};

describe("the ledger client's guards accept the live answers", () => {
  test.each([
    ["ledger-accounts.json", isAccountPage],
    ["ledger-account.json", isDetail],
    ["ledger-postings.json", isPostingsPage],
    ["ledger-preview-backdated.json", isPreview],
    ["ledger-preview-rolls.json", isPreview],
    ["ledger-preview-rejected.json", isPreview],
    ["ledger-forecast.json", isForecast],
    ["ledger-product.json", isProduct],
  ] as const)("%s", async (name, guard) => {
    expect(guard(await fixture(name))).toBe(true);
  });

  test("a wrong shape is refused", async () => {
    const a = await fixture<any>("ledger-account.json");
    expect(isDetail({ ...a, state: { ...a.state, positions: [{ name: "balance", amount: 1 }] } })).toBe(false);
    expect(isAccountPage({ accounts: [], next: "7", scanned_to: null, estimate: null })).toBe(false);
  });
});

describe("the ledger client", () => {
  test("reads go to the query API with their parameters; undefined ones are left out", async () => {
    const page = await fixture("ledger-accounts.json");
    const s = stub({ "/ledger/accounts": () => Response.json(page) });
    const l = createLedger("/ledger", "/ledger-commands", s.f);
    await l.accounts({ after: 20, status: "day_end_failed", limit: 20 });
    expect(s.calls[0]!.url).toBe("/ledger/accounts?after=20&status=day_end_failed&limit=20");
  });

  test("a preview posts the body to the query API", async () => {
    const p = await fixture("ledger-preview-backdated.json");
    const s = stub({ "/ledger/accounts/3/withdrawals/preview": () => Response.json(p) });
    const l = createLedger("/ledger", "/ledger-commands", s.f);
    const body = { txn_id: "t", amount: "5.00", value_date: "2027-01-02" };
    await l.preview(3, "withdrawal", body);
    expect(s.calls[0]!.init?.method).toBe("POST");
    expect(JSON.parse(String(s.calls[0]!.init?.body))).toEqual(body);
  });

  test("the three error shapes: problems, a proxy's error and message, and plain text", () => {
    const p = errorOf(409, JSON.stringify({ problems: ["the account's type is version 1"] }));
    expect([p.status, p.problems, p.message, p.retry]).toEqual([409, ["the account's type is version 1"], "the account's type is version 1", false]);
    const x = errorOf(502, JSON.stringify({ error: "upstream_unavailable", message: "the ledger at x did not answer" }));
    expect([x.error, x.message, x.retry]).toEqual(["upstream_unavailable", "the ledger at x did not answer", true]);
    const t = errorOf(404, "Not Found");
    expect([t.error, t.message]).toEqual(["http_404", "Not Found"]);
  });

  test("a commit: 200, 422 and 503 under repair are decided; an unknown 503 and a network failure ask for a retry", async () => {
    const s = stub({
      "/ledger-commands/accounts/1/": () => Response.json({ txn_id: "t", status: "accepted", booking_date: "2027-01-05", value_date: "2027-01-05", version: 4 }),
      "/ledger-commands/accounts/2/": () => Response.json({ txn_id: "t", status: "rejected", reason: "insufficient_funds", rule: "non_negative_balance", version: 4 }, { status: 422 }),
      "/ledger-commands/accounts/3/": () => Response.json({ txn_id: "t", status: "account_under_repair", day: "2027-01-04" }, { status: 503 }),
      "/ledger-commands/accounts/4/": () => Response.json({ txn_id: "t", status: "unknown", problems: ["the deadline passed"] }, { status: 503 }),
      "/ledger-commands/accounts/5/": () => Response.json({ txn_id: "t", status: "txn_id_conflict", problems: ["another command"] }, { status: 409 }),
    });
    const l = createLedger("/ledger", "/ledger-commands", s.f);
    const body = { txn_id: "t", amount: "1.00", value_date: "2027-01-05" };
    expect((await l.post(1, "deposit", body)).status).toBe(200);
    expect(s.calls[0]!.url).toBe("/ledger-commands/accounts/1/deposits");
    expect((await l.post(2, "withdrawal", body)).body.status).toBe("rejected");
    expect((await l.post(3, "deposit", body)).body.status).toBe("account_under_repair");
    const unknown = await l.post(4, "deposit", body).catch((e) => e);
    expect(unknown).toBeInstanceOf(LedgerError);
    expect([unknown.status, unknown.retry]).toEqual([503, true]);
    const conflict = await l.post(5, "deposit", body).catch((e) => e);
    expect([conflict.status, conflict.retry, conflict.message]).toEqual([409, false, "another command"]);
    const down = await l.post(6, "deposit", body).catch((e) => e);
    expect([down.error, down.retry]).toEqual(["network", true]);
  });
});
