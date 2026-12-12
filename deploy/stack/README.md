# The deployed stack

The stack the load harness runs its longer profiles on (`smoke`, `soak`, `throughput`): the whole platform in Docker Compose on one host, every port on `127.0.0.1`.

| Service | What | Host port |
|---|---|---|
| `kafka-1`, `kafka-2`, `kafka-3` | KRaft brokers (broker and controller each) with [`../kafka/broker.env`](../kafka/broker.env); inside the network `kafka-N:9092` | 19092, 19093, 19094 |
| `connect` | Kafka Connect with Debezium 3.7.1; its own topics replicated 3 times | 18083 |
| `postgres` | PostgreSQL 17 with pgmq, `wal_level=logical`, `max_connections=300`, group commit (`commit_delay=100`, `commit_siblings=3`: the profiling runs, 2,268/s to 2,869/s) and `autovacuum_naptime=10s`, data on the volume `pgdata`; the ledger's database `ledger` and the GL's `gl` | 15432 |
| `minio` | S3, with the buckets `archive`, `gl-days` and `recon` | 19000 |
| `mongodb` | MongoDB 7 with the read store's user and contract 5's read-only user `recon` | 27018 |
| `migrate` | one-shot, `hptp migrate`: the ledger's migrations; the other ledger roles and `init` start after it exits 0 | |
| `api` | `hptp api`: submissions and the operator API, on the simulated clock; stop grace 10 s | 18080 (commands), 18081 (operator), 18082 (query: the account UI, read only) |
| `batch-worker` | `hptp batch-worker`: the batch workers and the batch monitor, `WORKER_CONTAINERS` containers (`deploy.replicas`) of `WORKERS` batch workers each (`BATCH_WORKERS`), each deciding `BATCH_GROUP` lines a transaction; stop grace 45 s | |
| `sweep` | `hptp sweep`: the day-end sweep, one container; stop grace 30 s | |
| `topics` | one-shot, once the brokers are healthy: [`init/topics.sh`](init/topics.sh) creates `events` with the connector's topic settings and waits until every partition has a leader and its full ISR | |
| `init` | one-shot, once `migrate` and `topics` have exited 0: the repair role `ledger_repair`, `pg_stat_statements` in the ledger's database, and the connector [`../debezium/ledger-outbox.json`](../debezium/ledger-outbox.json) registered and running | |
| `readstore`, `gl`, `archiver`, `recon` | `hptp <role>`: the consumers, started after `init` exits 0 | |
| `load` | profile `load`: `hptp load` (`hptp-load serve --stack deployed`), the load harness's web UI and control API, started after `init` exits 0 | 8090 (`LOAD_PORT`) |

The ledger's four role services (plan 11), the consumers and `load` run the image `ghcr.io/freesidenomad/hptp-ledger:latest` (the `api` service carries its `build:`), built from this repository (with `../transaction-rules-0.2` as the build context `engine`) by `make up` when that directory exists, and pulled otherwise. The image holds the docker CLI and its compose plugin for `load`.

## The `load` service

`load` runs the harness from the image, so the stack and its runs need only Docker:
- **The Docker socket.** It mounts `/var/run/docker.sock` and drives the stack with `docker compose` (faults: `kill`, `stop`, `up -d --no-deps`; `POST /stack/reset`: `down -v`, `up -d`). That is full control of the host's Docker: acceptable for a local test stack only. It runs as root, because the socket belongs to root (`root:root 660` in Docker Desktop's VM, `root:docker` on Linux), so on Linux the files it writes in `runs/` and `products/` here belong to root.
- **The clone at its own path.** `HPTP_REPO_DIR` (the Makefile and `scripts/run-local.sh` set it to the clone) is mounted at that same path, and is the container's working directory: compose, run inside the container, hands the stack's relative bind mounts to the Docker daemon as host paths. The profiles, the products and this directory are read from it, and runs are written to its `runs/`.
- **The stack's network.** `HPTP_STACK_NETWORK=1`: the harness reaches `kafka-N:9092`, `postgres:5432`, `api:8080` and `:8081`, `connect:8083`, `minio:9000` and `mongodb:27017` rather than the 127.0.0.1 ports (the default, for `hptp-load` on the host).
- **Its address.** It listens on `0.0.0.0:8090` inside its container (`--allow-remote`), published on `127.0.0.1:8090` only. The port is the same inside and out (`LOAD_PORT` in `.env`): the API refuses a `Host` other than `127.0.0.1:<port>` or `localhost:<port>`.
- **The web UI.** The image holds the UI (`ui/`, built with Bun in the Dockerfile, at `/app/ui`; `HPTP_UI_DIR`), and `load` serves it on the same address: `http://127.0.0.1:8090/`. The UI calls the control API as `/harness/<route>` (the same routes as at the root) and Prometheus as `/prom/<path>`, proxied to `PROM_URL` (`http://prometheus:9090`); without the `metrics` profile `/prom` answers `502` and the UI shows metrics as off. The same Host and Origin checks cover the UI's files and both prefixes. No Bun or Node.js runs in the image.
- **A profile, so a reset leaves it running.** It is in the compose profile `load`: `make up` starts it with `--profile load`, while the harness's own `down -v` and `up -d` name no profile and so leave it running (compose reports the stack's network as still in use, keeps it, and `up -d` joins it again). `make down` removes it with the rest.

## Starting and stopping

From the repository root:

```bash
make up          # docker compose --profile load up -d (--build if ../transaction-rules-0.2
                 # exists), wait for migrate and init to exit 0, api's and sweep's
                 # health and load's; prints the UI's URL,
                 # http://127.0.0.1:8090/ (the control API on the same address)
make metrics     # deploy/stack/metrics-up with load: Prometheus and the exporters, the
                 # platform's /metrics on (METRICS.md); waits for every active target to
                 # be up (test: sh scripts/tests/metrics-targets.sh); prints http://127.0.0.1:9090
make preflight   # the brokers' settings, and the topic events once it exists
make smoke       # preflight, then hptp-load run harness/profiles/smoke.toml (about 5 minutes)
make soak        # the same with soak.toml: 1,000 accounts, every fault, over half an hour
make down        # docker compose --profile load down -v
```

`make preflight`, `smoke` and `soak` run `hptp-load` from the image, in a one-off container of the `load` service (`docker compose --profile load run --rm --no-deps -T --entrypoint hptp-load load ...`). With `HOST_LOAD=1` they, and the control API of `make up`, run `hptp-load` on the host instead (built with cargo; the stack's 127.0.0.1 ports).

**The staircase (plan 13).** `harness/profiles/staircase.toml` is the UI's default profile. It has 10,000 accounts and one history day, followed by the stair day. The stair day offers rising, open-loop rates: 500 to 4,000 TPS in 8 steps of 30 s each, after a 10 s warm-up. Commands are spread round-robin over the accounts, and each command's latency counts from its due time.

For each step, `results.json`'s `staircase` records:
- the offered rate;
- the decided/s and published/s medians;
- the answer latency (p50, p90, p99);
- rejects and errors;
- the late shares, by cause;
- the CPU probe.

It also records the knee, `max_sustained_per_s` and `assessed_steps`. The run also records `ledger_rows_start`, the ledger's rows when the stair begins.

Start a run from the UI, or `POST /runs` with `overrides.shape = {"staircase": {...}}` and `overrides.history_per_account`. A staircase needs `faults = "none"`, at least 200 commands a step, at most 3,000,000 commands a day, and at most 10,000 stair commands per account.

Always stop the stack with `make down`: a plain `docker compose down` (no `--profile load`) leaves `load` running. `make preflight`, `smoke` and `soak` refuse to start unless the stack is up (`make up` first).

Each run records, in `results.json`'s `commits`, the image's commit (`image`: `HPTP_IMAGE_COMMIT`, baked in from the build argument `GIT_SHA`, which CI sets to the commit and `make up`/`make build` to the clone's HEAD), the clone's (`clone`: `HPTP_CLONE_COMMIT`, passed by make and `scripts/run-local.sh`) and the `api` container's image ID (`ledger_image_id`; the four ledger roles run the one image). When the image and the clone differ, the run says so at its start and in `results.json`'s `notes`; it is not failed.

Without make, from the repository root:

```bash
export HPTP_REPO_DIR=$PWD HPTP_CLONE_COMMIT=$(git rev-parse HEAD)
docker compose -f deploy/stack/compose.yaml --profile load up -d
docker compose -f deploy/stack/compose.yaml --profile load run --rm --no-deps -T \
    --entrypoint hptp-load load run harness/profiles/smoke.toml
docker compose -f deploy/stack/compose.yaml --profile load down -v
```

**One run per stack.** The simulated clock never moves back and a run's data stays in the stores, so a run needs a fresh stack: `make down` then `make up`, or `POST /stack/reset` on the control API (`docker compose down -v`, `up -d`, leaving `load` running). A run refuses a stack whose clock is set, which has a transit, or whose archive is not empty.

## Settings

[`.env`](.env) holds the shared settings: passwords (test values; the stack listens on `127.0.0.1` only), host ports, and:
- **`API_DB_CONNECTIONS`** and **`PREPARED_STATEMENTS`** (compose.yaml, from the environment): each api's pool of connections for ledger transactions (on `sync-posting-a`, mechanism A: each request takes one, exclusively), 8 by default (1–64), and the service's statement cache, `on` by default (`off` prepares per query). The profiling runs' winners: 8 connections lifted the api's accept cap, and the statement cache raised throughput from 1,452/s to 2,332/s. A run passes its profile's values (`api_db_connections`, `prepared_statements`); a deployed profile that leaves them out gets 8 and on, a local one 1 and off, and a value set in the profile is kept (the local stack accepts 1–8 connections and no cache).
- **`GL_FIRST_DAY`**: the GL's and reconciliation's first day. Set it to the profile's first day before `make up` (`smoke` and `throughput` start on 2026-12-31). A run refuses a stack whose GL starts on another day.
- **`WORKERS`**, **`WORKER_CONTAINERS`** and **`BATCH_GROUP`**: the batch workers per batch-worker container (its `BATCH_WORKERS`), the `batch-worker` containers the stack starts with, and each worker's group: 8 × 1 by default, group 10 (docs/design/batch-intake.md). A run overrides them with `POST /runs` `overrides.workers`, `overrides.worker_containers` and `overrides.batch_group` (1–50, the deployed stack only), or `hptp-load run --workers N --worker-containers N`. Without the overrides, a run uses `WORKERS` from here (or the last run's workers), always 1 batch-worker container (`harness::control::RUN_WORKER_CONTAINERS`; `.env`'s `WORKER_CONTAINERS` is not a run's default) and group 10. `worker_containers` is 1–8 and the total, `workers` × `worker_containers`, at most 128, counted with the default `workers` when only `worker_containers` is given. The connection budget (`harness::control::check_total`) must be at most `max_connections=300`, and the harness refuses a run past it: `worker_containers` × (`workers` + 1 batch monitor + 1 transient connection that counts a failed pass) + `api_replicas` × (`api_db_connections` + 6: 1 operator, 1 query (the account UI's read-only connection), 2 batch upload (`BATCH_UPLOAD_CONNECTIONS`, which compose.yaml sets to 2 on every api: the budget assumes it) and 2 batch read) + 16 for the rest of the stack (sweep 1, GL 2, read store 1, recon 2 (its lock and its reads), Debezium 2, postgres-exporter 1, the harness up to 4, and PostgreSQL's 3 superuser-reserved slots). With the defaults (1 × 8 batch workers, one api, `API_DB_CONNECTIONS` 8) that is 1 × (8 + 2) + 1 × (8 + 6) + 16 = 40. A run's default is the same: a deployed profile that sets no `api_db_connections` or `prepared_statements` runs 8 connections with the statement cache on (`harness::profile::api_defaults`; the local stack keeps 1 and off). The harness passes all of them on every compose call; at a run's start it runs `up -d --no-deps batch-worker` with the run's values, waits until every batch-worker container is healthy, and checks the number of running `batch-worker` containers and each one's `BATCH_WORKERS`; it checks again after each ledger restart, and a difference stops the run. `results.json`'s `params` records `workers`, `worker_containers`, `workers_total` and `batch_group`.
- **`BATCH_MAX_LINES_PER_S`**: the batch rate cap, lines a second for each batch-worker container, shared evenly by its workers; 0 (off) by default. A worker sleeps after each committed group, holding no transaction and no row lock, on a schedule from its start, and the cap does not adapt to online latency. The service refuses a cap below `BATCH_GROUP × BATCH_WORKERS / 10` (a sleep over 10 s after a group). A run sets it with `POST /runs` `overrides.batch_max_lines_per_s` (the deployed stack only); a run without it is uncapped. `results.json`'s `params.batch_max_lines_per_s` records it, and the gauge `hptp_batch_max_lines_per_s` shows what the container runs.

To change the shape by hand, name only `batch-worker` (a bare `up -d` would run the one-shot `migrate` and `init` again), with the Makefile's settings:

```bash
WORKER_CONTAINERS=3 HPTP_REPO_DIR=$PWD PRODUCT_PATH=/app/products/everyday_savings.v2.json \
    docker compose -f deploy/stack/compose.yaml up -d --no-deps batch-worker
docker compose -f deploy/stack/compose.yaml ps -a      # three healthy batch-worker containers;
                                                       # migrate and init exited 0, not rerun
```

The ledger's `PRODUCT_PATH` also comes from the environment: the harness sets it when it restarts the ledger with another product. `make` pins it to the default product (a `PRODUCT_PATH` in the caller's shell is ignored); `make up STACK_PRODUCT_PATH=/app/products/<file>` starts the ledger with another. The repository's `products/` is mounted read-only at `/app/products`; `products/` here, where the harness writes the poisoned product of the day-end failure, at `/app/stack-products`.

A shell variable of the same name overrides `.env`, for compose and for `hptp-load` alike.

`hptp-load` itself reads two more: `HPTP_REPO_DIR`, the clone its profiles (`harness/profiles`), products (`products/`), this directory and its git commits are read from (default: the tree it was built from; `HPTP_STACK_DIR` still overrides this directory alone); and `HPTP_STACK_NETWORK=1`, which reaches the stack on its network rather than its 127.0.0.1 ports (and requires `HPTP_REPO_DIR`). Where git is missing, as in the image, a run's commits are null.

## Preflight

`hptp-load preflight` checks what contract 2 leaves to the deployment, through Kafka's admin API:
- each broker: `offsets.retention.minutes` at least 43200, `unclean.leader.election.enable` false, `auto.create.topics.enable` false;
- the topic `events`: replication factor 3 on every partition, `min.insync.replicas` 2, `cleanup.policy` delete, `retention.ms` 604800000, `segment.ms` 86400000, `message.timestamp.type` LogAppendTime, and no topic-level `unclean.leader.election.enable` true.

On this stack `topics` creates `events` before `init` registers the connector, so preflight checks the topic too. Left to the connector, the topic would be created by its first write, and an idempotent producer whose first batch fails while the new partitions' leaders settle can retry `OUT_OF_ORDER_SEQUENCE_NUMBER` for ever (KAFKA-14359): that partition's events never arrive. Where the topic does not exist yet it is reported "not created yet". A run checks the brokers before it starts and the topic after its first opening, before any other command. Any difference is named and stops the run.

Any deployment must pre-create the `events` topic, as `init/topics.sh` does, because Connect's auto-create can hit Kafka bug KAFKA-14359 and stall publishing.

## Faults

The harness applies the profile's faults with `docker compose kill <service>` (or `stop` for a graceful restart) and `docker compose up -d --no-deps <service>`. A ledger restart stops (or kills) `api`, `api-extra`, `batch-worker` and `sweep` together and starts them again with the new `PRODUCT_PATH`, so no two products run at once; each `stop` waits for its service's own stop grace period. A consumer that exits is restarted by Docker (`restart: on-failure`); one that Docker restarts five times during a run counts as stopped.

## Batch measurement

`harness/profiles/batch.toml` (`intake = "batch"`) sends 1 January's postings, about 1,000,000, as batch files (`PUT /batches/{batch_id}`, at most `batch_lines` lines a file); the openings stay online. The harness uploads the files one after another, waits until each is `finished` (within `drain_timeout`; a parked partition stops the run at once), reads its results and checks every line against the model, in file order per account (V3; the ledger is the truth: each line's outcome event, and V4–V9 after the drain, as for an online run). Duplicates' second copies and the conflicting copies go in one later file, after their first copies are decided. A batch run takes no faults and no staircase.

Run these on a quiet machine, one run per fresh stack, and compare each run's `decide` µs before blaming the code (a busy host skews them). The commands need `jq`.

`POST /stack/reset` returns at once while the reset runs, and a `POST /runs` sent meanwhile is refused with `409 reset_active`; so each run first waits until `GET /stack`'s `reset.state` is `done` (`failed` stops the loop), then starts, then polls `GET /runs/{run_id}` until its `state` is `passed`, `failed` or `stopped`.

```bash
H=http://127.0.0.1:8090
# start a run on a fresh stack and wait for it to end: run '<POST /runs body>'
run() {
  curl -sf -X POST $H/stack/reset > /dev/null || return 1
  while :; do
    r=$(curl -sf $H/stack | jq -r '.reset.state // "none"')
    [ "$r" = done ] && break
    [ "$r" = failed ] && { curl -s $H/stack | jq .reset; return 1; }
    sleep 5
  done
  id=$(curl -sf -X POST $H/runs -H 'content-type: application/json' -d "$1" | jq -r .run_id)
  [ -n "$id" ] && [ "$id" != null ] || return 1
  while :; do
    s=$(curl -sf $H/runs/$id | jq -r .state)
    case "$s" in passed|failed|stopped) echo "$id $s"; break ;; esac
    sleep 30
  done
}

# Batch alone: BATCH_WORKERS 4, 8, 16 × BATCH_GROUP 5, 10, 20, 50 (12 runs)
make down && make metrics
for w in 4 8 16; do for g in 5 10 20 50; do
  run "{\"profile\":\"batch\",\"overrides\":{\"workers\":$w,\"worker_containers\":1,\"batch_group\":$g}}" || break 2
done; done
```

A batch run takes no `shape` override with a staircase (it is refused with `400 bad_override`); an open or closed `shape` shapes only the online openings.

Online latency beside a running batch is measured on the mixed profile: see "Mixed measurement".

Report from each run's `results.json` and Prometheus:
- lines per second: `rate(hptp_batch_lines_total[1m])`, and its total against the file's lines;
- WAL bytes and syncs per line: the `pg_stat_wal` deltas of `results.json`'s `wal` window for 1 January (intake to barrier, so the upload's COPY is included), divided by the lines;
- the time to finish: each batch's `uploaded_at` to `finished_at` (`GET /batches/{batch_id}`; also in `results.json`'s `notes`);
- the upload's own time: the `PUT`'s latency (`notes`: `PUT … ms`);
- online p50/p99 against online alone: see "Mixed measurement";
- online lock waits (the profile report's waits, `ledger backends` row, which includes `batch-upload-*`);
- `hptp_batch_lock_retries_total`;
- slot lag and retained WAL during the load (`pg_replication_slots`: `pg_current_wal_lsn() - confirmed_flush_lsn`, and `pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)`).

Choosing the default batch settings is a later, separate study.

## Mixed measurement

`harness/profiles/mixed.toml` (`intake = "mixed"`) runs `staircase.toml`'s stair (500 to 4,000 TPS, 8 steps of 30 s after 10 s of warm-up: 250 s, 545,000 draws) on a seeded half of the 10,000 accounts, while the other half's postings drain as batch files beside it. With its seed (20261211) and `online_share` 0.5:
- 4,970 accounts post online; the stair's draws are spread over them (about 110 each);
- 5,029 batch accounts draw `commands_per_day` postings each on 2 January, built into files before the stair starts and uploaded when the online sends begin;
- after the online sends end, every batch line is checked against the model, then the later file (duplicates' second copies, conflicting copies) is drained and checked. A failure in either half stops the run.

Mixed runs are shaped through the API (`POST /runs` overrides, as below), not the UI's pills: the UI starts the profile with its own settings.

Batches drain one at a time, in upload order, so several files drain back to back. A file holds at most 1,000,000 lines (`BATCH_MAX_LINES`): a larger batch is more files. Each drain outlasts the 250 s stair when its lines are at least the cap × 300.

| cap (lines/s) | `commands_per_day` | lines on 2 January | files | drain at the cap |
|---|---|---|---|---|
| 500 | 30 | 150,800 | 1 | about 302 s |
| 1,000 | 60 | 301,591 | 1 | about 302 s |
| 2,000 | 120 | 603,189 | 1 | about 302 s |

Each run also has a later file (about 0.55% of the lines) and small drains on other days (31 December's opening deposits of the batch set, 5,030 lines). The baseline is the `staircase` profile at 4,971 accounts: its 4,970 eligible accounts take the same stair at the same draws per account, online only.

With `run` from "Batch measurement":

```bash
H=http://127.0.0.1:8090
make down && make metrics
# the online-only baseline
run '{"profile":"staircase","overrides":{"accounts":4971}}'
# mixed staircases at three caps, each batch sized to outlast the stair (commands_per_day = cap × 3 / 50)
for cap in 500 1000 2000; do
  run "{\"profile\":\"mixed\",\"overrides\":{\"batch_max_lines_per_s\":$cap,\"commands_per_day\":$((cap * 3 / 50))}}" || break
done
```

What each run's `results.json` must show:
- `status.state` `passed`, and `findings.unexpected` 0;
- the baseline: `params.intake` `"online"`, `batch` empty, `staircase.assessed_steps` 8;
- each mixed run:
  - `params.intake` `"mixed"`, `params.online_share` 0.5, `params.batch_max_lines_per_s` the cap, `params.commands_per_day` as above;
  - in `batch`, the first record with `day` `"2027-01-02"`: `files` 1, `lines` as in the table, `outlasted_online` `true`, and `lines_per_s` at most the cap (the upload is included, so a little below it). A later record of the same day is the later file;
  - `staircase.assessed_steps` 8; `headline.decided_per_s_*`, `answered_p99_ms` and the steps are the online answers only (a note says so);
  - Prometheus `hptp_batch_max_lines_per_s` equal to the cap during the run.

A record with `outlasted_online` `false` means the drain ended before the stair did: raise `commands_per_day` and run again. Compare each mixed run's step p99 with the baseline's, and each run's `decide` µs (the profile report) before blaming the code: a busy host skews runs.

## Parked and stalled partitions

A partition whose passes keep ending abnormally (`BATCH_MAX_FAILED_PASSES` in a row) is parked: its message waits in reliable-command's TSQ, no line is failed, and its batch stays `queued`. `hptp_batch_partitions_parked` above 0 is the alert. `GET /batches/{batch_id}` lists them in `parked` (partition numbers, ascending; `parked_partitions` is their count); the operator fixes the cause and resumes each one with `POST /batches/{batch_id}/partitions/{p}/resume` on the operator listener (with the operator token). A resume that answers `503` found the partition's lease held for 15 s: try again.

Batches drain one at a time, in upload order. A parked partition therefore blocks every batch uploaded after its batch: they stay `queued`, with no parked partitions of their own, until the parked one is resumed and its batch finishes. The alert is the same, `hptp_batch_partitions_parked` above 0; `GET /batches?state=queued` on the operator listener lists the queued batches by `seq`, newest first: those with `waiting` true wait, and the one with the lowest `seq` and `waiting` false holds the parked partition. With strict order, a capped pass can also outlive the 60 s message visibility or the 45 s stop grace; both are consistent (the message is hidden again, or the pass resumes at its first undecided line), and keeping a partition's lines small against the cap avoids it.

If batches are waiting and none is released (for example after a batch was finished by SQL), the next upload releases the oldest waiting batch.

`hptp_batch_partition_stalled_seconds` rising while `hptp_batch_partitions_parked` is 0 means a partition is open but no pass moves it. The usual cause is a resume cut short after it reopened the partition and before it released the TSQ entry: re-run the resume (it answers `resumed` once the entry is retried). Otherwise read the batch workers' logs.

## As built

**Plan 11, Task 7 step 1: smoke on the split roles (2026-12-09).** The image was built from f9070e3. In it, `migrate`, `topics` and `init` exited 0, and `api`, `worker` and `sweep` were healthy. Both runs used `workers` 4 and `worker_containers` 1, and both passed: correctness and liveness passed, performance is not set yet. Each sent 9891 commands, accepted 9878 and published 9832, with 0 findings and no failed checks.

| Run | Started with | Published/s (median) | Accept p99 | Publish p99 | Ordinary roll | Drain |
|---|---|---|---|---|---|---|
| `20261209T223008Z-smoke` | `make up`, `make smoke` | 287 | 22.4 ms | 1146 ms | 0.98 s | 191 s |
| `20261209T223547Z-smoke` | a fresh clone through `scripts/run-local.sh` (`HPTP_SMOKE=1`) | 282 | 12.6 ms | 973 ms | 0.98 s | 225 s |

**Plan 11 baseline: the worker shapes (2026-12-09).** Profile `harness/profiles/baseline.toml` (5,000 accounts, one full-volume day of about 110,000 commands, closed load c = 256), each run on a fresh `make metrics` stack (the metrics profile on), image 1a25318, 10 CPUs and 20.9 GB in Docker. The day's intake lasted 91–270 s, so each window is that intake (not 5 minutes). Busy is `rate(hptp_worker_handle_seconds_sum)` per container, in workers' worth.

| Shape (containers × workers) | Published/s median / p5 | Accept p99 | Publish p99 | Worker busy | `read_grouped_head` share | Postgres CPU mean / peak | Outcome |
|---|---|---|---|---|---|---|---|
| B1: 1 × 4 | 272 / 208 (Prometheus) | 399 ms | n/a | 1.0 of 4 | 49.0 % (7.1 ms/call) | 297 % / 442 % | failed liveness: queue to 78k; a conflict waited over 120 s behind it |
| B2: 2 × 4 | 668.5 / 196 | 1,264 ms | 13,533 ms | 2.0 + 2.0 of 8 | 46.0 % (1.9 ms) | 291 % / 390 % | passed; queue to 7.6k |
| B4: 4 × 4 | 840 / 322 | 684 ms | 1,400 ms | 1.2 each, 4.7 of 16 | 45.4 % (1.6 ms) | 312 % / 342 % | passed; queue under 200 |
| C16: 1 × 16 | 841.5 / 297 | 841 ms | 1,532 ms | 7.0 of 16 | 46.1 % (1.6 ms) | 322 % / 403 % | passed (drained, verified, 0 findings) |

One container of 4 workers is worker-bound (about 270/s while accept runs at about 1,300/s); two containers reach about 650/s; at 16 workers, in four containers or one, the run is bound by accept (the single `api` at about 285 ms p50 under c = 256, near 850/s) and the workers are mostly idle, so this load cannot separate process from database. One process of 16 spends about 50 % more handle time per command than four of 4 (8.9 vs 6.0 ms). pgmq's `read_grouped_head` is 45–49 % of database time in every shape and its cost grows with queue depth (7.1 ms per call at B1's backlog, 1.6 ms when shallow); Postgres used about 3 of 10 cores. B1's failure is the harness's 120 s stall limit on a single missing outcome, not the ledger. Full figures: the research repo's plan 11 baseline results.
