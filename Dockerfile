# syntax=docker/dockerfile:1
# The ledger service image. Build from this repository with the engine as a second context:
#   docker build --build-context engine=../transaction-rules-0.2 -t hptp-ledger .
FROM rust:1.85-bookworm AS build
# the workspace's path dependency is ../transaction-rules-0.2: only what its build reads
# (its manifest, its sources, and GUIDE.md, which its docs include), not its target directory
COPY --from=engine Cargo.toml GUIDE.md /src/transaction-rules-0.2/
COPY --from=engine src /src/transaction-rules-0.2/src
COPY . /src/hptp-ledger
WORKDIR /src/hptp-ledger
# the registry and target directory are build caches: a source change rebuilds only the
# workspace's own crates
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/hptp-ledger/target \
    cargo build --release --locked -p service \
    && cp target/release/hptp-ledger /usr/local/bin/hptp-ledger

FROM debian:bookworm-slim
# tzdata: jiff reads the time zones of transits from /usr/share/zoneinfo
RUN apt-get update && apt-get install -y --no-install-recommends curl tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 ledger
COPY --from=build /usr/local/bin/hptp-ledger /usr/local/bin/hptp-ledger
COPY products /app/products
WORKDIR /app
ENV PRODUCT_PATH=/app/products/everyday_savings.v2.json \
    COMMAND_ADDR=0.0.0.0:8080 \
    OPERATOR_ADDR=0.0.0.0:8081
EXPOSE 8080 8081
USER ledger
# on COMMAND_ADDR's port; COMMAND_ADDR must bind 0.0.0.0 or 127.0.0.1
HEALTHCHECK --interval=10s --timeout=3s --retries=3 \
    CMD curl -fsS "http://127.0.0.1:${COMMAND_ADDR##*:}/health" || exit 1
ENTRYPOINT ["hptp-ledger"]
