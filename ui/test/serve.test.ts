import { afterEach, describe, expect, test } from "bun:test";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { startServer } from "../server/serve";

const stops: Array<() => void> = [];
afterEach(() => { while (stops.length) stops.pop()!(); });
const serve = (opts: Parameters<typeof Bun.serve>[0]) => { const s = Bun.serve(opts); stops.push(() => s.stop(true)); return s; };
const ui = (opts: Partial<Parameters<typeof startServer>[0]> = {}) => {
  const s = startServer({ port: 0, harnessUrl: "http://127.0.0.1:1", promUrl: "http://127.0.0.1:1",
    ledgerUrl: "http://127.0.0.1:1", ledgerCommandsUrl: "http://127.0.0.1:1", ...opts });
  stops.push(() => s.stop(true)); return s;
};

describe("UI server proxy", () => {
  test("/harness/runs reaches the stub harness, prefix stripped, Host rewritten, Origin dropped", async () => {
    let seen: { path: string; host: string | null; origin: string | null } | undefined;
    const harness = serve({ port: 0, hostname: "127.0.0.1", fetch(req) {
      seen = { path: new URL(req.url).pathname + new URL(req.url).search, host: req.headers.get("host"), origin: req.headers.get("origin") };
      return Response.json([{ run_id: "r1" }]);
    } });
    const s = ui({ harnessUrl: `http://127.0.0.1:${harness.port}` });
    const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs?x=1`);
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual([{ run_id: "r1" }]);
    expect(seen).toEqual({ path: "/runs?x=1", host: `127.0.0.1:${harness.port}`, origin: null });
  });

  test("a POST with the UI's own Origin is proxied, without that Origin, with its body", async () => {
    let seen: { origin: string | null; body: string; ct: string | null } | undefined;
    const harness = serve({ port: 0, hostname: "127.0.0.1", async fetch(req) {
      seen = { origin: req.headers.get("origin"), body: await req.text(), ct: req.headers.get("content-type") };
      return Response.json({ run_id: "r" }, { status: 201 });
    } });
    const s = ui({ harnessUrl: `http://127.0.0.1:${harness.port}` });
    const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs`, {
      method: "POST", headers: { "content-type": "application/json", origin: `http://127.0.0.1:${s.port}` }, body: '{"profile":"smoke"}',
    });
    expect(res.status).toBe(201);
    expect(seen).toEqual({ origin: null, body: '{"profile":"smoke"}', ct: "application/json" });
  });

  test("/prom/* reaches Prometheus", async () => {
    const prom = serve({ port: 0, hostname: "127.0.0.1", fetch: (req) => Response.json({ path: new URL(req.url).pathname + new URL(req.url).search }) });
    const s = ui({ promUrl: `http://127.0.0.1:${prom.port}` });
    const res = await fetch(`http://127.0.0.1:${s.port}/prom/api/v1/query?query=up`);
    expect(await res.json()).toEqual({ path: "/api/v1/query?query=up" });
  });

  test("/ledger/* reaches the query API and /ledger-commands/* posts reach the command API, with their bodies", async () => {
    const stub = (name: string) => serve({ port: 0, hostname: "127.0.0.1", async fetch(req) {
      const u = new URL(req.url);
      return Response.json({ name, method: req.method, path: u.pathname + u.search, body: await req.text(), ct: req.headers.get("content-type") },
        { status: name === "commands" ? 422 : 200 });
    } });
    const ledger = stub("query"), commands = stub("commands");
    const s = ui({ ledgerUrl: `http://127.0.0.1:${ledger.port}`, ledgerCommandsUrl: `http://127.0.0.1:${commands.port}` });
    const base = `http://127.0.0.1:${s.port}`;
    expect(await (await fetch(`${base}/ledger/accounts?limit=20`)).json()).toEqual(
      { name: "query", method: "GET", path: "/accounts?limit=20", body: "", ct: null });
    const post = (path: string) => fetch(`${base}${path}`, {
      method: "POST", headers: { "content-type": "application/json", origin: base }, body: '{"amount":"1.00"}' });
    expect(await (await post("/ledger/accounts/3/withdrawals/preview")).json()).toEqual(
      { name: "query", method: "POST", path: "/accounts/3/withdrawals/preview", body: '{"amount":"1.00"}', ct: "application/json" });
    // a rejection's 422 and its body pass through
    const r = await post("/ledger-commands/accounts/3/withdrawals");
    expect(r.status).toBe(422);
    expect(await r.json()).toEqual(
      { name: "commands", method: "POST", path: "/accounts/3/withdrawals", body: '{"amount":"1.00"}', ct: "application/json" });
    // the command API takes only a deposit's or a withdrawal's post from the UI
    expect((await fetch(`${base}/ledger-commands/accounts/3/deposits`)).status).toBe(405);
    expect((await post("/ledger-commands/accounts")).status).toBe(404);
    expect((await post("/ledger-commands/accounts/3/other")).status).toBe(404);
    // another origin's post is refused before it is forwarded
    const foreign = await fetch(`${base}/ledger-commands/accounts/3/deposits`, {
      method: "POST", headers: { "content-type": "application/json", origin: "http://evil.example" }, body: "{}" });
    expect(foreign.status).toBe(403);
    // the ledger off: 502
    const off = ui();
    expect((await fetch(`http://127.0.0.1:${off.port}/ledger/product`)).status).toBe(502);
  });

  test("an upstream error status and body pass through; an unreachable upstream is 502", async () => {
    const harness = serve({ port: 0, hostname: "127.0.0.1", fetch: () => Response.json({ error: "no_run", message: "x" }, { status: 404 }) });
    const s = ui({ harnessUrl: `http://127.0.0.1:${harness.port}` });
    const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs/z`);
    expect(res.status).toBe(404);
    expect((await res.json() as any).error).toBe("no_run");
    const s2 = ui();
    expect((await fetch(`http://127.0.0.1:${s2.port}/harness/runs`)).status).toBe(502);
  });

  test("an SSE response is passed through with each event as it arrives", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    const enc = new TextEncoder();
    const harness = serve({ port: 0, hostname: "127.0.0.1", idleTimeout: 0, fetch: () => new Response(new ReadableStream({
      async start(c) {
        c.enqueue(enc.encode('event: snapshot\ndata: {"n":1}\n\n'));
        await gate;
        c.enqueue(enc.encode('event: snapshot\ndata: {"n":2}\n\n'));
        c.close();
      } }), { headers: { "content-type": "text/event-stream" } }) });
    const s = ui({ harnessUrl: `http://127.0.0.1:${harness.port}` });
    const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs/r/metrics/stream`);
    expect(res.headers.get("content-type")).toContain("text/event-stream");
    const reader = res.body!.getReader();
    const dec = new TextDecoder();
    const first = await reader.read();
    expect(dec.decode(first.value)).toContain('"n":1');   // arrived before the stub released the second
    release();
    let rest = "";
    for (;;) { const r = await reader.read(); if (r.done) break; rest += dec.decode(r.value); }
    expect(rest).toContain('"n":2');
  });
});

describe("UI server refusals", () => {
  test("a request with Host: evil.example is refused 403", async () => {
    const s = ui();
    const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs`, { headers: { Host: "evil.example" } });
    expect(res.status).toBe(403);
    expect((await res.json() as any).error).toBe("bad_host");
    const res2 = await fetch(`http://127.0.0.1:${s.port}/`, { headers: { Host: "evil.example" } });
    expect(res2.status).toBe(403);
  });

  test("localhost:<port> is an accepted Host", async () => {
    const harness = serve({ port: 0, hostname: "127.0.0.1", fetch: () => Response.json([]) });
    const s = ui({ harnessUrl: `http://127.0.0.1:${harness.port}` });
    const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs`, { headers: { Host: `localhost:${s.port}` } });
    expect(res.status).toBe(200);
  });

  test("a PUT/DELETE/PATCH with a foreign Origin is refused 403 too", async () => {
    const s = ui();
    for (const method of ["PUT", "DELETE", "PATCH"]) {
      const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs/x`, { method, headers: { origin: "http://evil.example" } });
      expect([method, res.status]).toEqual([method, 403]);
    }
  });

  test("a POST whose Origin is another origin is refused 403 and never reaches the harness", async () => {
    let hit = 0;
    const harness = serve({ port: 0, hostname: "127.0.0.1", fetch: () => { hit++; return Response.json({}); } });
    const s = ui({ harnessUrl: `http://127.0.0.1:${harness.port}` });
    const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs`, {
      method: "POST", headers: { origin: "http://evil.example", "content-type": "application/json" }, body: "{}",
    });
    expect(res.status).toBe(403);
    expect((await res.json() as any).error).toBe("bad_origin");
    expect(hit).toBe(0);
  });
});

describe("--replay", () => {
  const recording = async (files: Record<string, unknown[]>) => {
    const dir = await mkdtemp(join(tmpdir(), "replay-"));
    for (const [name, rows] of Object.entries(files)) await writeFile(join(dir, name), rows.map((r) => JSON.stringify(r)).join("\n") + "\n");
    return dir;
  };

  test("a replay has no ledger: the account pages get 502", async () => {
    const dir = await recording({});
    const s = ui({ replayDir: dir });
    expect((await fetch(`http://127.0.0.1:${s.port}/ledger/accounts`)).status).toBe(502);
  });

  test("serves the recording's stream events with their recorded spacing", async () => {
    const dir = await recording({ "stream.jsonl": [
      { t_ms: 0, event: "snapshot", data: { n: 1 } },
      { t_ms: 200, event: "snapshot", data: { n: 2 } },
      { t_ms: 400, event: "ended", data: { state: "passed" } },
    ] });
    const s = ui({ replayDir: dir });
    const res = await fetch(`http://127.0.0.1:${s.port}/harness/runs/r1/metrics/stream`);
    expect(res.headers.get("content-type")).toContain("text/event-stream");
    const reader = res.body!.getReader(); const dec = new TextDecoder();
    const arrivals: Array<{ at: number; text: string }> = [];
    const t0 = performance.now();
    for (;;) { const r = await reader.read(); if (r.done) break; arrivals.push({ at: performance.now() - t0, text: dec.decode(r.value) }); }
    const all = arrivals.map((a) => a.text).join("");
    expect(all).toContain('event: snapshot\ndata: {"n":1}\n\n');
    expect(all).toContain('event: ended\ndata: {"state":"passed"}\n\n');
    const when = (needle: string) => arrivals.find((a) => a.text.includes(needle))!.at;
    expect(when('"n":1')).toBeLessThan(120);
    expect(when('"n":2') - when('"n":1')).toBeGreaterThan(150);
    expect(when("ended") - when('"n":2')).toBeGreaterThan(150);
  });

  const readAll = async (res: Response) => {
    const reader = res.body!.getReader(); const dec = new TextDecoder(); const out: Array<{ at: number; text: string }> = [];
    const t0 = performance.now();
    for (;;) { const r = await reader.read(); if (r.done) break; out.push({ at: performance.now() - t0, text: dec.decode(r.value) }); }
    return out;
  };

  test("a recording whose first row is at t_ms 30000 replays without the 30 s gap", async () => {
    const dir = await recording({
      "stream.jsonl": [
        { t_ms: 30000, run: "r1", event: "snapshot", data: { n: 1 } },
        { t_ms: 30150, run: "r1", event: "ended", data: { n: 2 } },
      ],
      "harness.jsonl": [
        { t_ms: 29000, method: "GET", path: "/runs", status: 200, body: [{ v: 1 }] },
        { t_ms: 29200, method: "GET", path: "/runs", status: 200, body: [{ v: 2 }] },
      ],
    });
    const s = ui({ replayDir: dir });
    const t0 = performance.now();
    const arr = await readAll(await fetch(`http://127.0.0.1:${s.port}/harness/runs/r1/metrics/stream`));
    expect(performance.now() - t0).toBeLessThan(1000);
    expect(arr.map((a) => a.text).join("")).toContain('"n":2');
    // plain answers are rebased to the first recorded request (29000)
    expect(await (await fetch(`http://127.0.0.1:${s.port}/harness/runs`)).json()).toEqual([{ v: 1 }]);
    await Bun.sleep(250);
    expect(await (await fetch(`http://127.0.0.1:${s.port}/harness/runs`)).json()).toEqual([{ v: 2 }]);
  });

  test("two runs in one recording replay separately, each from its own first row", async () => {
    const dir = await recording({ "stream.jsonl": [
      { t_ms: 1000, run: "a", event: "snapshot", data: { who: "a1" } },
      { t_ms: 1100, run: "a", event: "ended", data: { who: "a2" } },
      { t_ms: 50000, run: "b", event: "snapshot", data: { who: "b1" } },
      { t_ms: 50100, run: "b", event: "ended", data: { who: "b2" } },
    ] });
    const s = ui({ replayDir: dir });
    const t0 = performance.now();
    const b = (await readAll(await fetch(`http://127.0.0.1:${s.port}/harness/runs/b/metrics/stream`))).map((x) => x.text).join("");
    const a = (await readAll(await fetch(`http://127.0.0.1:${s.port}/harness/runs/a/metrics/stream`))).map((x) => x.text).join("");
    expect(performance.now() - t0).toBeLessThan(1500);
    expect(b).toContain("b1"); expect(b).toContain("b2"); expect(b).not.toContain("a1");
    expect(a).toContain("a1"); expect(a).toContain("a2"); expect(a).not.toContain("b1");
  });

  test("plain requests get the latest answer at or before the elapsed time; the first before any", async () => {
    const dir = await recording({
      "harness.jsonl": [
        { t_ms: 0, method: "GET", path: "/runs", status: 200, body: [{ v: 1 }] },
        { t_ms: 300, method: "GET", path: "/runs", status: 200, body: [{ v: 2 }] },
        { t_ms: 0, method: "GET", path: "/stack", status: 404, body: { error: "not_found", message: "x" } },
      ],
      "prom.jsonl": [
        { t_ms: 0, query: "up", body: { status: "success", data: { resultType: "vector", result: [] } } },
      ],
    });
    const s = ui({ replayDir: dir });
    const get = (p: string) => fetch(`http://127.0.0.1:${s.port}${p}`);
    expect(await (await get("/harness/runs")).json()).toEqual([{ v: 1 }]);
    const stack = await get("/harness/stack");
    expect(stack.status).toBe(404);
    await Bun.sleep(350);
    expect(await (await get("/harness/runs")).json()).toEqual([{ v: 2 }]);
    const prom = await get("/prom/api/v1/query?query=up");
    expect((await prom.json() as any).status).toBe("success");
    expect((await get("/prom/api/v1/query?query=nothing")).status).toBe(404);
    expect((await get("/harness/profiles")).status).toBe(404);
  });
});

describe("recorder", () => {
  test("records plain answers, the stream and prom queries in the replay format, and replay serves them back", async () => {
    const { createRecorder } = await import("../server/record");
    const dir = await mkdtemp(join(tmpdir(), "rec-"));
    const harness = serve({ port: 0, hostname: "127.0.0.1", idleTimeout: 0, fetch(req) {
      const p = new URL(req.url).pathname;
      if (p.endsWith("/stream")) return new Response('event: snapshot\ndata: {"n":1}\n\nevent: ended\ndata: {"s":1}\n\n', { headers: { "content-type": "text/event-stream" } });
      return Response.json([{ run_id: "r1" }]);
    } });
    const prom = serve({ port: 0, hostname: "127.0.0.1", fetch: () => Response.json({ status: "success", data: { resultType: "vector", result: [] } }) });
    const s = ui({ harnessUrl: `http://127.0.0.1:${harness.port}`, promUrl: `http://127.0.0.1:${prom.port}`, recorder: createRecorder(dir) });
    const u = `http://127.0.0.1:${s.port}`;
    await (await fetch(`${u}/harness/runs`)).text();
    await (await fetch(`${u}/harness/runs/r1/metrics/stream`)).text();
    await (await fetch(`${u}/prom/api/v1/query?query=up`)).text();
    await Bun.sleep(50);
    const lines = async (f: string) => (await Bun.file(join(dir, f)).text()).trim().split("\n").map((l) => JSON.parse(l));
    expect((await lines("harness.jsonl"))[0]).toMatchObject({ method: "GET", path: "/runs", status: 200, body: [{ run_id: "r1" }] });
    expect((await lines("stream.jsonl")).map((r) => [r.run, r.event, r.data])).toEqual([["r1", "snapshot", { n: 1 }], ["r1", "ended", { s: 1 }]]);
    expect((await lines("prom.jsonl"))[0]).toMatchObject({ query: "up" });
    const r = ui({ replayDir: dir });
    expect(await (await fetch(`http://127.0.0.1:${r.port}/harness/runs`)).json()).toEqual([{ run_id: "r1" }]);
  });
});
