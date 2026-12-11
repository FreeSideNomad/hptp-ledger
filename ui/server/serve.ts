import { join, resolve, sep } from "node:path";
import { sseMessages } from "../src/api/sse";
import { loadReplay } from "./replay";

export const DEFAULT_PORT = 5173;
export const DEFAULT_HARNESS = "http://127.0.0.1:8090";
export const DEFAULT_PROM = "http://127.0.0.1:9090";
/** The account pages: the ledger's query API (`QUERY_ADDR`) and its command API. */
export const DEFAULT_LEDGER = "http://127.0.0.1:8082";
export const DEFAULT_LEDGER_COMMANDS = "http://127.0.0.1:8080";
/** How long the ledger's proxies wait: a dry-run waits up to 5 s for a permit, then runs. */
const LEDGER_TIMEOUT_MS = 30_000;

/** Hooks the recorder (server/record.ts) uses to see what passes through the proxies. */
export interface Recorder {
  harness(row: { method: string; path: string; status: number; body: unknown }): void;
  stream(row: { run: string; event: string; data: unknown }): void;
  prom(row: { query: string; body: unknown }): void;
}

export interface ServeOptions {
  port?: number;
  harnessUrl?: string;
  promUrl?: string;
  ledgerUrl?: string;
  ledgerCommandsUrl?: string;
  /** Serve a recording in place of both proxies. */
  replayDir?: string;
  /** Serve the app through Bun's HTML import with hot reload, instead of `dist/`. */
  dev?: boolean;
  distDir?: string;
  recorder?: Recorder;
}

const HOP_BY_HOP = ["connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailer",
  "transfer-encoding", "upgrade", "content-encoding", "content-length"];
// Not forwarded upstream: the browser's Host and Origin (the harness refuses a foreign one),
// plus compression, which Bun's fetch would undo and the proxy would then mislabel.
const DROP_REQUEST = [...HOP_BY_HOP, "host", "origin", "referer", "accept-encoding", "cookie"];

const refuse = (status: number, error: string, message: string) => Response.json({ error, message }, { status });

function strip(headers: Headers, names: string[]): Headers {
  const out = new Headers(headers);
  for (const n of names) out.delete(n);
  return out;
}

async function parseSseTee(body: ReadableStream<Uint8Array>, rec: Recorder, run: string) {
  for await (const m of sseMessages(body)) {
    let data: unknown = m.data;
    try { data = JSON.parse(m.data); } catch { /* keep text */ }
    rec.stream({ run, event: m.event, data });
  }
}

export function startServer(opts: ServeOptions = {}) {
  const harnessUrl = (opts.harnessUrl ?? process.env.HARNESS_URL ?? DEFAULT_HARNESS).replace(/\/$/, "");
  const promUrl = (opts.promUrl ?? process.env.PROM_URL ?? DEFAULT_PROM).replace(/\/$/, "");
  const ledgerUrl = (opts.ledgerUrl ?? process.env.LEDGER_URL ?? DEFAULT_LEDGER).replace(/\/$/, "");
  const ledgerCommandsUrl = (opts.ledgerCommandsUrl ?? process.env.LEDGER_COMMANDS_URL ?? DEFAULT_LEDGER_COMMANDS).replace(/\/$/, "");
  const dist = resolve(opts.distDir ?? join(import.meta.dir, "..", "dist"));
  const replayP = opts.replayDir ? loadReplay(opts.replayDir) : null;
  const rec = opts.recorder;

  async function proxy(req: Request, upstream: string, path: string, kind: "harness" | "prom" | "ledger"): Promise<Response> {
    const url = new URL(req.url);
    const target = upstream + path + url.search;
    let res: Response;
    try {
      res = await fetch(target, {
        method: req.method,
        headers: strip(req.headers, DROP_REQUEST),
        body: req.method === "GET" || req.method === "HEAD" ? undefined : await req.arrayBuffer(),
        signal: kind === "ledger" ? AbortSignal.any([req.signal, AbortSignal.timeout(LEDGER_TIMEOUT_MS)]) : req.signal,
        redirect: "manual",
      });
    } catch (e) {
      if (req.signal.aborted) return new Response(null, { status: 499 });
      return refuse(502, "upstream_unavailable", `${kind} at ${upstream} did not answer: ${(e as Error).message}`);
    }
    const headers = strip(res.headers, HOP_BY_HOP);
    const isSse = (res.headers.get("content-type") ?? "").includes("text/event-stream");
    if (isSse) {
      headers.set("cache-control", "no-cache");
      let body = res.body;
      if (rec && body) { const [a, b] = body.tee(); void parseSseTee(b, rec, /^\/runs\/([^/]+)\//.exec(path)?.[1] ?? "").catch(() => {}); body = a; }
      return new Response(body, { status: res.status, headers }); // streamed, never buffered
    }
    const bytes = await res.arrayBuffer();
    if (rec && kind !== "ledger") {
      const text = new TextDecoder().decode(bytes);
      let body: unknown = text;
      try { body = JSON.parse(text); } catch { /* keep text */ }
      if (kind === "harness") rec.harness({ method: req.method, path: path + url.search, status: res.status, body });
      else rec.prom({ query: url.searchParams.get("query") ?? "", body });
    }
    return new Response(bytes, { status: res.status, headers });
  }

  async function staticFile(pathname: string): Promise<Response> {
    const rel = pathname === "/" ? "/index.html" : pathname;
    const file = resolve(join(dist, rel));
    if (file !== dist && !file.startsWith(dist + sep)) return new Response("Not found", { status: 404 });
    const f = Bun.file(file);
    return (await f.exists()) ? new Response(f) : new Response("Not found", { status: 404 });
  }

  let self!: ReturnType<typeof Bun.serve>;
  const allowedHosts = () => [`127.0.0.1:${self.port}`, `localhost:${self.port}`];
  const allowedOrigins = () => allowedHosts().map((h) => `http://${h}`);

  async function handle(req: Request): Promise<Response> {
    if (!allowedHosts().includes(req.headers.get("host") ?? "")) {
      return refuse(403, "bad_host", "Host is not this server's own");
    }
    const origin = req.headers.get("origin");
    if (req.method !== "GET" && req.method !== "HEAD" && origin !== null && !allowedOrigins().includes(origin)) {
      return refuse(403, "bad_origin", "Origin is not this server's own");
    }
    const url = new URL(req.url);
    const p = url.pathname;
    const under = (prefix: string) => (p === prefix || p.startsWith(prefix + "/") ? p.slice(prefix.length) || "/" : null);
    const h = under("/harness");
    const pr = under("/prom");
    const lc = under("/ledger-commands");
    const l = lc === null ? under("/ledger") : null;

    if (replayP) {
      const replay = await replayP;
      if (h !== null) {
        if (req.method === "GET" && /^\/runs\/[^/]+\/metrics\/stream$/.test(h)) return replay.stream(/^\/runs\/([^/]+)\//.exec(h)![1]!, req.signal);
        return replay.harness(req.method, h + url.search);
      }
      if (pr !== null) return replay.prom(url.searchParams.get("query") ?? "");
      // a recording holds no ledger: the account pages show it as unreachable
      if (l !== null || lc !== null) return refuse(502, "upstream_unavailable", "a replay has no ledger");
    } else {
      if (h !== null) return proxy(req, harnessUrl, h, "harness");
      if (pr !== null) return proxy(req, promUrl, pr, "prom");
      if (l !== null) return proxy(req, ledgerUrl, l, "ledger");
      // only the command API's posts: the account pages read through the query API
      if (lc !== null) {
        if (req.method !== "POST") return refuse(405, "method_not_allowed", "only posts go to the command API");
        if (!/^\/accounts\/\d+\/(deposits|withdrawals)$/.test(lc)) return refuse(404, "no_route", "only deposits and withdrawals go to the command API");
        return proxy(req, ledgerCommandsUrl, lc, "ledger");
      }
    }
    if (req.method !== "GET" && req.method !== "HEAD") return refuse(405, "method_not_allowed", "read only");
    return staticFile(p);
  }

  const common = {
    port: opts.port ?? DEFAULT_PORT,
    hostname: "127.0.0.1",
    idleTimeout: 0, // SSE streams stay open
    fetch: handle,
  };
  if (opts.dev) {
    // Bun's HTML import: bundles and hot-reloads the app. "/" is served by Bun itself, so the
    // Host check does not cover this one static page; the proxies behind it are checked.
    const index = require("../index.html");
    self = Bun.serve({ ...common, development: true, routes: { "/": index.default ?? index } });
  } else {
    self = Bun.serve(common);
  }
  return self;
}

export function parseArgs(argv: string[]): ServeOptions & { out?: string } {
  const o: ServeOptions & { out?: string } = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--dev") o.dev = true;
    else if (a === "--replay") o.replayDir = argv[++i];
    else if (a === "--port") o.port = Number(argv[++i]);
    else if (a === "--out") o.out = argv[++i];
    else throw new Error(`unknown argument ${a}`);
  }
  return o;
}

if (import.meta.main) {
  const o = parseArgs(process.argv.slice(2));
  const s = startServer(o);
  const mode = o.replayDir ? `replaying ${o.replayDir}` : `proxying ${process.env.HARNESS_URL ?? DEFAULT_HARNESS}, ${process.env.PROM_URL ?? DEFAULT_PROM} and the ledger at ${process.env.LEDGER_URL ?? DEFAULT_LEDGER} (commands ${process.env.LEDGER_COMMANDS_URL ?? DEFAULT_LEDGER_COMMANDS})`;
  console.log(`hptp-load-ui on http://127.0.0.1:${s.port} (${mode})`);
}
