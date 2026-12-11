# ui: the load harness web UI

A web UI for the load harness in `../harness` (`hptp-load serve`). It lives in hptp-ledger as
`ui/`; every command below runs from this directory unless it says otherwise.
It starts and stops runs, shows a live run, reads platform counters from Prometheus, and
compares finished runs. It decides nothing about a run: the harness's checks and criteria
stay in the harness.

Bun, React 19, TypeScript (strict), Zustand 5, uPlot. The API types follow what plan 10's
control API serializes at hptp-ledger commit 3c7bfe5 (see `src/api/types.ts`).

## Screens

- **Live** (plan 13): the **Runs** panel lists the runs that are going (Attach) and the ten
  newest ended ones (Open, with their max sustained rate). **＋ New run** shows the start form.
  While no run is followed, the newest running run is followed, and the URL carries the
  followed run (`?run=<id>`). A running run shows:
  - the header: state, the three criteria, and Stop;
  - the KPIs (decided/s, p99 answer, published/s, p99 publish);
  - the component diagram;
  - the time chart: decided/s, published/s, and the plan's offered/s for a staircase;
  - for a staircase, throughput and latency against offered load, filling step by step, with
    the step table.

  An ended run shows its report: what it ran, the knee, max sustained, the same charts and
  table, and the findings.
- **The start form.** It defaults to a **staircase** (a profile with `[load] kind =
  "staircase"`, such as `harness/profiles/staircase.toml`):
  - start TPS, step TPS, steps, step secs and warm-up;
  - the history commands per account before the stair day;
  - accounts.

  Closed and open loops are still offered. A profile that injects faults cannot run a
  staircase.
- **Compare**: capacity against the data volume.
  - It has two charts: one against accounts, and one against the ledger rows at the stair's
    start (history).
  - The metric is one of: max sustained decided/s, p99 at max sustained, or p50 at the first
    step.
  - Only passed staircase runs are charted. Runs on a slower machine (by the CPU probe of
    step 0) are hidden until asked for.
  - The selected runs' curves are shown against offered load, and their published/s over time.
  - The runs table has sections by data volume; runs from before plan 13 come last.
  - A chart with fewer than two x values says why instead of drawing a single column (the
    single-x rule).
- **Profile**: a run's profiling report.

## In the image

The UI ships in the hptp-ledger image: the Dockerfile builds it with Bun (`bun install
--frozen-lockfile && bun run build`) and copies `dist/` to `/app/ui`, and the `load` role
(`hptp-load serve`, the `load` service of `deploy/stack`) serves it, with no Bun or Node.js at
runtime. `make up` prints its URL, `http://127.0.0.1:8090/`. The harness does what
`server/serve.ts` does in production: the files (`index.html` for a path that names no file),
the control API under `/harness` as well as at its root, and `/prom/*` proxied to `PROM_URL`
(`502` when Prometheus is off), behind the same Host and Origin checks. From the repository root, `hptp-load serve
--ui-dir ui/dist` serves a local build the same way. The rest of this page is for developing the UI.

## Setup

```sh
bun install
bun test            # unit tests, happy-dom
bun run typecheck   # tsc --noEmit
bun run build       # writes dist/
```

## Three ways to run it in development

The UI server listens on `127.0.0.1:5173` only. It proxies `/harness/*` to the harness
(`HARNESS_URL`, default `http://127.0.0.1:8090`, prefix stripped) and `/prom/*` to Prometheus
(`PROM_URL`, default `http://127.0.0.1:9090`), so the browser has one origin and neither
upstream needs CORS. It refuses a request whose `Host` is not `127.0.0.1:5173` or
`localhost:5173` (`403 bad_host`) and a `POST` with a foreign `Origin` (`403 bad_origin`).
Towards the harness it sets `Host` to the harness's own and does not forward `Origin`.
Server-sent events are streamed through unbuffered.

1. **`bun run dev`, against a live harness.** From the repository root, start `hptp-load serve
   --addr 127.0.0.1:8090 --ui-origin http://127.0.0.1:5173` (the `harness` crate) and, for
   platform counters, the deployed stack with the `metrics` profile
   (`../deploy/stack/METRICS.md`); then, here, `bun run dev`. Bun's HTML import bundles the app with hot reload.
2. **`bun run dev --replay <dir>`.** Serves a recorded session in place of both proxies; no harness
   or Prometheus needed. See "Recordings".
3. **`bun run build`, then `bun run start`.** Serves `dist/` with the same proxies.

## Recordings

`bun run record --out <dir>` runs the server with its proxies and writes what passes through
into `<dir>`, one JSON-lines file per kind. Use the UI as normal, then stop it with Ctrl-C.
`t_ms` is milliseconds since the recording started.

| File | One line per | Fields |
|---|---|---|
| `harness.jsonl` | plain (non-stream) harness answer | `{t_ms, method, path, status, body}`; `path` is the harness path with its query string, `body` the parsed JSON (or text) |
| `stream.jsonl` | SSE event of `/runs/{id}/metrics/stream` | `{t_ms, run, event, data}`; `run` is the run id the stream belongs to, `data` the parsed JSON |
| `prom.jsonl` | Prometheus instant query | `{t_ms, query, body}`; `body` is Prometheus's JSON answer |

`--replay <dir>` answers:

- a plain harness request with the **latest recorded answer for the same method and path whose
  `t_ms` is at or before the elapsed time** (the clock starts at the first request); before the
  first recorded answer's time, the first one. Unrecorded requests get `404 not_recorded`, so a
  `POST` (start, stop, reset) only works if it was recorded;
- the metrics stream of a run id by replaying only that run's rows of `stream.jsonl` (rows without
  a `run` belong to every run), rebased to that run's first row: each is sent when its `t_ms`
  spacing from that first row has passed since the client connected;
- a Prometheus query the same way as a plain request, matched on the `query` parameter; a worker
  query not recorded as sent (`sum by (instance, worker ...`) falls back to its form before plan 11
  (`sum by (worker ...`), so recordings of one worker container still replay.

Hand-written fixtures, one per route of the control API, are in `test/fixtures/`; recordings of
real runs go beside them in `test/fixtures/<profile>-<date>/`.
