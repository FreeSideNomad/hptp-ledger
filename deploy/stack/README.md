# The deployed stack

The stack the load harness runs its longer profiles on (`smoke`, `soak`, `throughput`): the whole platform in Docker Compose on one host, every port on `127.0.0.1`.

| Service | What | Host port |
|---|---|---|
| `kafka-1`, `kafka-2`, `kafka-3` | KRaft brokers (broker and controller each) with [`../kafka/broker.env`](../kafka/broker.env); inside the network `kafka-N:9092` | 19092, 19093, 19094 |
| `connect` | Kafka Connect with Debezium 3.7.1; its own topics replicated 3 times | 18083 |
| `postgres` | PostgreSQL 17 with pgmq, `wal_level=logical`, `max_connections=300`, data on the volume `pgdata`; the ledger's database `ledger` and the GL's `gl` | 15432 |
| `minio` | S3, with the buckets `archive`, `gl-days` and `recon` | 19000 |
| `mongodb` | MongoDB 7 with the read store's user and contract 5's read-only user `recon` | 27018 |
| `ledger` | `hptp all`: the ledger service, on the simulated clock | 18080 (commands), 18081 (operator) |
| `init` | one-shot, once the ledger has migrated: the repair role `ledger_repair` and the connector [`../debezium/ledger-outbox.json`](../debezium/ledger-outbox.json) registered and running | |
| `readstore`, `gl`, `archiver`, `recon` | `hptp <role>`: the consumers, started after `init` exits 0 | |

The platform services run the image `ghcr.io/freesidenomad/hptp-ledger:latest`, built from this repository (with `../transaction-rules-0.2` as the build context `engine`) by `make up`.

## Starting and stopping

From the repository root:

```bash
make up          # docker compose up -d --build, wait for the ledger and init, then
                 # hptp-load serve --stack deployed on 127.0.0.1:8090 (pid in runs/)
make preflight   # the brokers' settings, and the topic events once it exists
make smoke       # preflight, then hptp-load run harness/profiles/smoke.toml (a few minutes)
make soak        # the same with soak.toml: 1,000 accounts, every fault, over half an hour
make down        # the control API stopped, then docker compose down -v
```

Without make: `docker compose -f deploy/stack/compose.yaml up -d`, then `cargo run --release -p harness --bin hptp-load -- run harness/profiles/smoke.toml`.

**One run per stack.** The simulated clock never moves back and a run's data stays in the stores, so a run needs a fresh stack: `make down` then `make up`, or `POST /stack/reset` on the control API (`docker compose down -v`, `up -d`). A run refuses a stack whose clock is set, which has a transit, or whose archive is not empty.

## Settings

[`.env`](.env) holds the shared settings: passwords (test values; the stack listens on `127.0.0.1` only), host ports, and:
- **`GL_FIRST_DAY`**: the GL's and reconciliation's first day. Set it to the profile's first day before `make up` (`smoke` and `throughput` start on 2026-12-31). A run refuses a stack whose GL starts on another day.
- **`WORKERS`**: the ledger's intake workers unless a run overrides them. The harness passes `WORKERS` on every compose call, recreates the ledger when a run asks for other workers, and checks the ledger container's `WORKERS` after each restart.

The ledger's `PRODUCT_PATH` also comes from the environment: the harness sets it when it restarts the ledger with another product. `make` pins it to the default product (a `PRODUCT_PATH` in the caller's shell is ignored); `make up STACK_PRODUCT_PATH=/app/products/<file>` starts the ledger with another. The repository's `products/` is mounted read-only at `/app/products`; `products/` here, where the harness writes the poisoned product of the day-end failure, at `/app/stack-products`.

A shell variable of the same name overrides `.env`, for compose and for `hptp-load` alike.

## Preflight

`hptp-load preflight` checks what contract 2 leaves to the deployment, through Kafka's admin API:
- each broker: `offsets.retention.minutes` at least 43200, `unclean.leader.election.enable` false, `auto.create.topics.enable` false;
- the topic `events`: replication factor 3 on every partition, `min.insync.replicas` 2, `cleanup.policy` delete, `retention.ms` 604800000, `segment.ms` 86400000, `message.timestamp.type` LogAppendTime, and no topic-level `unclean.leader.election.enable` true.

The connector creates `events` with its first event, so before a run the topic is reported "not created yet". A run checks the brokers before it starts and the topic after its first opening, before any other command. Any difference is named and stops the run.

## Why a run restarts the read store and the GL

The connector creates `events` with the run's first event, so the read store and the GL, which `subscribe` to it at start, subscribe to a topic that does not exist yet. librdkafka finds it only at its next metadata refresh (`topic.metadata.refresh.interval.ms`, 5 minutes by default), and until then they read nothing: their lag, and the GL's and reconciliation's output lag, would carry that delay. So once preflight has checked the new topic, the harness runs `docker compose restart readstore gl` and waits for both to run; they then find the topic at once. The archiver and reconciliation wait for the topic before they assign its partitions, and need no restart. (`Local` starts its consumers after the topic exists.)

## Faults

The harness applies the profile's faults with `docker compose kill <service>` (or `stop` for a graceful restart) and `docker compose up -d --no-deps <service>`. A consumer that exits is restarted by Docker (`restart: on-failure`); one that Docker restarts five times during a run counts as stopped.
