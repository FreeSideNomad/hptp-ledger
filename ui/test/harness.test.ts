import { afterEach, describe, expect, test } from "bun:test";
import { HarnessError, createHarness } from "../src/api/harness";
import { isStatus } from "../src/api/types";
import { fixture, fixtureText } from "./fixtures";

let stub: ReturnType<typeof Bun.serve> | undefined;
afterEach(() => { stub?.stop(true); stub = undefined; });
const base = () => `http://127.0.0.1:${stub!.port}`;

describe("harness client", () => {
  test("fileUrl names a run's report file under the base, each part encoded (final review B, I5)", () => {
    const h = createHarness("/harness");
    expect(h.fileUrl("20270101T100000Z-baseline", "flame-api-def456.svg"))
      .toBe("/harness/runs/20270101T100000Z-baseline/files/flame-api-def456.svg");
    expect(h.fileUrl("r1", "../x")).toBe("/harness/runs/r1/files/..%2Fx");
  });

  test("start posts application/json with the body shape of ask 1", async () => {
    let seen: { method: string; ct: string | null; body: unknown; path: string } | undefined;
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", async fetch(req) {
      seen = { method: req.method, ct: req.headers.get("content-type"), body: await req.json(), path: new URL(req.url).pathname };
      return Response.json(await fixture("runs.post.json"), { status: 201 });
    } });
    const h = createHarness(base());
    const req = await fixture<any>("runs.post.request.json");
    const id = await h.start(req.profile, req.seed, req.overrides);
    expect(id).toBe("20261209T101500Z-smoke");
    expect(seen!.method).toBe("POST");
    expect(seen!.path).toBe("/runs");
    expect(seen!.ct).toBe("application/json");
    expect(seen!.body).toEqual(req);
  });

  test("start omits seed and overrides when not given", async () => {
    let body: unknown;
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", async fetch(req) {
      body = await req.json(); return Response.json({ run_id: "x" }, { status: 201 });
    } });
    await createHarness(base()).start("smoke");
    expect(body).toEqual({ profile: "smoke" });
  });

  test("stream delivers snapshots in order, then onEnded once with the final Status, and closes", async () => {
    const sse = await fixtureText("runs-id-metrics-stream.sse");
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () =>
      new Response(sse, { headers: { "content-type": "text/event-stream" } }) });
    const ats: unknown[] = []; const ended: unknown[] = [];
    const s = createHarness(base()).stream("r1", (snap) => ats.push(snap.at), (st) => ended.push(st));
    await s.done;
    expect(ats).toEqual(["2026-12-09T10:21:51.417702Z", "2026-12-09T10:21:52.418093Z"]);
    expect(ended.length).toBe(1);
    expect(isStatus(ended[0])).toBe(true);
    expect((ended[0] as any).state).toBe("passed");
    expect(s.closed).toBe(true);
  });

  test("stream: events split across chunks are reassembled; onEnded is not called twice", async () => {
    const sse = await fixtureText("runs-id-metrics-stream.sse");
    const enc = new TextEncoder();
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response(new ReadableStream({
      async start(c) {
        const bytes = enc.encode(sse + sse.slice(sse.indexOf("event: ended")));
        for (let i = 0; i < bytes.length; i += 37) { c.enqueue(bytes.slice(i, i + 37)); await Bun.sleep(1); }
        c.close();
      } }), { headers: { "content-type": "text/event-stream" } }) });
    let n = 0, e = 0;
    const s = createHarness(base()).stream("r1", () => n++, () => e++);
    await s.done;
    expect([n, e]).toEqual([2, 1]);
  });

  test("an error body {error, message} becomes a typed error carrying error", async () => {
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", async fetch() {
      return Response.json(await fixture("error.json"), { status: 409 });
    } });
    const h = createHarness(base());
    const err = await h.start("smoke").catch((e) => e);
    expect(err).toBeInstanceOf(HarnessError);
    expect(err.error).toBe("run_active");
    expect(err.status).toBe(409);
    expect(err.message).toContain("not ended");
    expect(err.runId).toBe("20261209T101500Z-smoke");
  });

  test("resetStack resolves on 202 with an empty body", async () => {
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response(null, { status: 202 }) });
    await expect(createHarness(base()).resetStack()).resolves.toBeUndefined();
  });

  test("bad_request and reset_active come through as typed errors", async () => {
    for (const [status, error, message] of [[400, "bad_request", "profile: a profile's name is required"], [409, "reset_active", "a stack reset is running"]] as const) {
      stub?.stop(true);
      stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => Response.json({ error, message }, { status }) });
      const err = await createHarness(base()).start("smoke").catch((e) => e);
      expect([err.error, err.status, err.message]).toEqual([error, status, message]);
    }
  });

  test("stop and resetStack send Content-Type: application/json (plan 10 refuses a POST without it, even empty)", async () => {
    const seen: Array<[string, string | null]> = [];
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", async fetch(req) {
      seen.push([`${req.method} ${new URL(req.url).pathname}`, req.headers.get("content-type")]);
      return req.url.endsWith("/stop") ? Response.json(await fixture("runs-id-stop.json"), { status: 202 }) : new Response(null, { status: 202 });
    } });
    const h = createHarness(base());
    await h.stop("r1"); await h.resetStack();
    expect(seen).toEqual([["POST /runs/r1/stop", "application/json"], ["POST /stack/reset", "application/json"]]);
  });

  test("a plain-text error body (axum's 404 and 405) keeps the status and uses the text as the message", async () => {
    for (const [status, text] of [[404, ""], [405, "Method Not Allowed"]] as const) {
      stub?.stop(true);
      stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response(text, { status, headers: { "content-type": "text/plain; charset=utf-8" } }) });
      const err = await createHarness(base()).status("r1").catch((e) => e);
      expect(err).toBeInstanceOf(HarnessError);
      expect([err.error, err.status, err.message]).toEqual([`http_${status}`, status, text || `HTTP ${status}`]);
    }
    stub?.stop(true);
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response("Method Not Allowed", { status: 405 }) });
    const errs: any[] = [];
    await createHarness(base()).stream("r1", () => {}, () => {}, (e) => errs.push(e)).done;
    expect([errs[0].error, errs[0].status, errs[0].message]).toEqual(["http_405", 405, "Method Not Allowed"]);
  });

  test("a body that does not match the types is an error, not data", async () => {
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => Response.json({ nope: 1 }) });
    const err = await createHarness(base()).status("r1").catch((e) => e);
    expect(err).toBeInstanceOf(HarnessError);
    expect(err.error).toBe("bad_response");
  });

  test("each route reaches its path", async () => {
    const seen: string[] = [];
    const files: Record<string, string> = {
      "GET /profiles": "profiles.json", "GET /runs": "runs.json", "GET /runs/r1": "runs-id.json",
      "POST /runs/r1/stop": "runs-id-stop.json", "GET /runs/r1/findings": "runs-id-findings.json",
      "GET /runs/r1/results": "runs-id-results.json", "GET /stack": "stack.json",
      "POST /stack/reset": "", "GET /runs/r1/metrics": "runs-id-metrics.json",
    };
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", async fetch(req) {
      const key = `${req.method} ${new URL(req.url).pathname}`; seen.push(key);
      // POST /stack/reset is 202 with an empty body (api.rs `reset`)
      if (files[key] === "") return new Response(null, { status: 202 });
      return Response.json(await fixture(files[key]!));
    } });
    const h = createHarness(base());
    await h.profiles(); await h.runs(); await h.status("r1"); await h.stop("r1"); await h.findings("r1");
    await h.results("r1"); await h.stack(); await h.resetStack(); await h.metrics("r1");
    expect(seen).toEqual(Object.keys(files).sort((a, b) => seen.indexOf(a) - seen.indexOf(b)));
    expect(seen.length).toBe(9);
  });

  const sseStub = (text: string) => {
    stub = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response(text, { headers: { "content-type": "text/event-stream" } }) });
  };
  const run = async (text: string) => {
    sseStub(text);
    const errs: any[] = []; let snaps = 0, ended = 0;
    const s = createHarness(base()).stream("r1", () => snaps++, () => ended++, (e) => errs.push(e));
    await s.done;
    return { errs, snaps, ended, s };
  };

  test("a stream that closes without ended calls onError(stream_closed)", async () => {
    const sse = await fixtureText("runs-id-metrics-stream.sse");
    const { errs, ended } = await run(sse.slice(0, sse.indexOf("event: ended")));
    expect(ended).toBe(0);
    expect(errs.length).toBe(1);
    expect(errs[0]).toBeInstanceOf(HarnessError);
    expect(errs[0].error).toBe("stream_closed");
  });

  test("an unparsable or invalid snapshot calls onError(bad_event) and stops", async () => {
    for (const data of ["{not json", '{"at":1}']) {
      const { errs, snaps, s } = await run(`event: snapshot\ndata: ${data}\n\n`);
      expect(snaps).toBe(0);
      expect(errs.map((e) => e.error)).toEqual(["bad_event"]);
      expect(s.closed).toBe(true);
    }
  });

  test("an ended that fails isStatus calls onError(bad_event), not onEnded", async () => {
    const { errs, ended } = await run('event: ended\ndata: {"state":"passed"}\n\n');
    expect(ended).toBe(0);
    expect(errs.map((e) => e.error)).toEqual(["bad_event"]);
  });
});
