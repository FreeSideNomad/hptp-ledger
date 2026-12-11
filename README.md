# hptp-ledger

A high-throughput deposit ledger on PostgreSQL. Commands such as deposits and withdrawals arrive over HTTP and are queued in order per account. The ledger applies them, and each change goes to an outbox in the same transaction. Debezium publishes the outbox to Kafka, and independent consumers build what depends on the ledger:
- an archive of every event;
- a general ledger (GL);
- a read store;
- a daily reconciliation report.

The ledger is the source of truth. Each consumer detects when it has fallen out of step with the ledger and repairs itself by reading the ledger.

## Quick start

To run the whole stack on a Mac, you need Docker Desktop (with Compose) and git:

```bash
curl -fsSL https://raw.githubusercontent.com/FreeSideNomad/hptp-ledger/main/scripts/run-local.sh | bash
```

It clones `~/hptp-ledger` (or updates it), pulls the latest image, starts the stack and the load harness's web UI and control API, checks the stack's Kafka settings and prints the UI's URL (`http://127.0.0.1:8090/`). Everything runs from the image: it builds nothing, so you don't need Rust or the transaction-rules engine. Then, in `~/hptp-ledger`:

```bash
make smoke      # the smoke profile, from the image (about 5 minutes)
make down       # stop and remove the stack
```

Always stop the stack with `make down`: a plain `docker compose down` leaves the `load` service running. `HPTP_SMOKE=1` makes the script run the smoke profile itself.

Each run's `results.json` records, under `commits`, the commit the image was built from (`image`) and the clone's (`clone`), and notes it when they differ: the image is `:latest`, built from `main`, so with another `HPTP_REF` the code run is `main`'s while the profiles and stack settings are the branch's (the script warns).

The control API runs in the stack's `load` service, which mounts `/var/run/docker.sock`: it restarts services and resets the stack itself, so it has full control of this machine's Docker. That is acceptable for a local test stack only; don't run it on a shared host.

The one-liner works once the load-harness work (plan 10) is merged to `main` and the image workflow has published the new `ghcr.io/freesidenomad/hptp-ledger:latest`. [`scripts/run-local.sh`](scripts/run-local.sh) lists its settings, for example `HPTP_DIR` and `HPTP_REF`.

## Layout

| Crate | Binary | What it does |
|---|---|---|
| `crates/ledger` | | The ledger core: accounts, transactions, the pending day-end and the roll, on PostgreSQL. |
| `crates/intake` | | The command API, plus the handler that runs commands through the ledger. Queueing, order per account, retries and the troubleshooting queue come from [`reliable-command`](https://crates.io/crates/reliable-command). |
| `crates/service` | `hptp-ledger` | The ledger service: the command API, the operator API, the intake workers and the roll-in sweep in one process. |
| `crates/cdc` | | The Debezium connector registration (`deploy/debezium/ledger-outbox.json`) that publishes the outbox to the Kafka topic `events`, with tests against Debezium. |
| `crates/completeness` | | A library, with no I/O of its own, that tells a consumer whether its copy of an account is complete, and how to resume or repair it if not. |
| `crates/archiver` | `hptp-archiver` | Writes every message of `events` to object storage as Parquet. |
| `crates/gl` | `hptp-gl` | Maps postings to debit and credit GL accounts with versioned rules, and writes each transit's complete days as Parquet with a manifest. |
| `crates/readstore` | `hptp-readstore` | Keeps the read model in MongoDB, and repairs a diverged account from the ledger. |
| `crates/recon` | `hptp-recon` | Recomputes every account's positions from its postings, totals each transit day, compares the totals with the ledger and writes the day-end report. |
| `crates/hptp` | `hptp` | The image's entry point: `hptp <role>` runs the role's binary. |
| `harness` | `hptp-load` | The load harness: profiles, a reference model, the stacks, faults, checks and measurements. |
| `crates/skeleton` | | A minimal consumer that checks the event chain. It is used in tests and is not deployed. |

`products/` holds the deposit product definitions the ledger loads (`PRODUCT_PATH`), `deploy/` holds deployment configuration, and `scripts/` holds helper scripts.

## Building

This repository needs version 0.2 of the [transaction-rules](https://github.com/FreeSideNomad/transaction-rules) engine checked out beside it as `../transaction-rules-0.2`, on its `engine-0.2` branch:

```bash
git clone -b engine-0.2 https://github.com/FreeSideNomad/transaction-rules.git ../transaction-rules-0.2
```

You also need Rust 1.85 or later and Docker.

```bash
cargo build --workspace
```

## Testing

```bash
cargo test --workspace
```

Most integration tests start real PostgreSQL, Kafka, Kafka Connect with Debezium, MinIO and MongoDB containers through [Testcontainers](https://crates.io/crates/testcontainers), so Docker must be running. A full run needs several GB of Docker disk space. `scripts/docker-cleanup.sh` removes stopped test containers, unused volumes, dangling images and old build cache. It never touches running containers or images in use.

## Running the ledger service locally

```bash
docker build --build-context engine=../transaction-rules-0.2 -t hptp-ledger .
OPERATOR_TOKEN=$(openssl rand -hex 16) docker compose up -d
```

This starts PostgreSQL 17 with pgmq and the ledger service. The command API is on `127.0.0.1:8080`, the operator API on `127.0.0.1:8081`, and the account UI's read-only query API on `127.0.0.1:8082` (`QUERY_ADDR`; off unless set).

The image holds every binary behind one entry point, `hptp <role>`: `all` is the ledger service, and `archiver`, `gl`, `readstore`, `recon` and `load` are the others (`docker run --rm hptp-ledger help` lists them).

The ledger binary splits into roles, `hptp <role>`:

| Role | Runs | Replicas |
|---|---|---|
| `migrate` | applies the schema, then exits | one-shot |
| `api` | the command API (8080), the operator API (8081) and, with `QUERY_ADDR`, the query API (8082) | N |
| `worker` | the intake workers, with `/health` | N containers, each `WORKERS` workers |
| `sweep` | the sweep | one |
| `all` | everything above in one process (the default; the local run) | one |

On this branch (`sync-posting-a`, mechanism A of the sync-posting design) the `api` decides each command in its request and answers the decision: it runs the ledger transaction on a pool of `API_DB_CONNECTIONS` exclusive connections (`api-<host>-<i>`, each with `statement_timeout` from `COMMAND_STATEMENT_TIMEOUT_SECS` and a 20 s idle-in-transaction timeout), one request per account at a time, within `API_REQUEST_DEADLINE_MS` (then `503 unknown`). No command is queued: the `worker` role (and `all`) starts no intake worker, whatever `WORKERS` says, and reports ready with none. A pool connection that closes is replaced in the background; the process exits only when no pool connection has been open for 10 s. The local stack (`harness/src/stack/local.rs`) runs the run's `api_db_connections` (1–8 there; `ci` runs 4).

## Load testing

The load harness (`harness/`, binary `hptp-load`) drives the whole platform through simulated days and checks every output against a reference model. Its `ci` profile runs on containers it starts itself, as part of `cargo test`. The longer profiles run on the deployed stack in `deploy/stack`, through the `Makefile`, with `hptp-load` from the image: only Docker is needed.

```bash
make up         # the stack (three Kafka brokers, Debezium, PostgreSQL, MinIO, MongoDB,
                # the service and its consumers) and its `load` service: prints the UI's
                # URL, http://127.0.0.1:8090/ (the control API on the same address)
make metrics    # the same with Prometheus and the exporters, for the UI's figures
make smoke      # preflight, then the smoke profile (about 5 minutes, no faults)
make soak       # the soak profile: every fault, over half an hour
make down       # everything removed: each run needs a new stack
```

`make up` builds the image only when `../transaction-rules-0.2` is beside the clone, and otherwise uses the pulled one. `make smoke`, `make soak` and `make preflight` run `hptp-load` in a one-off container of the `load` service on the stack's network; the runs are written to `runs/`. `HOST_LOAD=1` runs `hptp-load` on this machine instead (built with cargo; see Building). `make help` lists the targets.

The `load` service mounts `/var/run/docker.sock` (and the clone, at its own path) because the harness drives the stack with `docker compose`: kills and restarts for faults, `down -v` and `up -d` for `POST /stack/reset`. That is full control of the host's Docker, acceptable for a local test stack only. [`deploy/stack/README.md`](deploy/stack/README.md) describes the stack, its settings and how to run `hptp-load` against it.

## Design

The specifications, architecture contracts, design notes and reviews are kept in a separate research repository.

## License

MIT. See [LICENSE](LICENSE).
