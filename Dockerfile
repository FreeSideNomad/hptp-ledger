# syntax=docker/dockerfile:1
# The platform image: every binary, and `hptp <role>` as the entry point (`hptp help` lists
# the roles: `all` is the ledger service). Build from this repository with the engine as a
# second context:
#   docker build --build-context engine=../transaction-rules-0.2 -t hptp-ledger .
# No HEALTHCHECK: each compose service has its own (the consumers serve no /health).
# The docker CLI and its compose plugin, for the `load` service (hptp-load serve on the
# deployed stack drives `docker compose` through the host's socket): static binaries from
# Docker's official CLI image, pinned by digest (the index: BuildKit picks the build's arch).
FROM docker:28.5.1-cli@sha256:9190b0613792e658a7783cf14b2d5ace5941bb68ede7276922ea36ee457d76ad AS docker-cli

# The web UI (ui/, React): built here with Bun, served by the `load` role (hptp-load serve) from
# /app/ui; no Bun or Node.js in the runtime image. Pinned by digest (the index).
FROM oven/bun:1.3.10@sha256:b86c67b531d87b4db11470d9b2bd0c519b1976eee6fcd71634e73abfa6230d2e AS ui
WORKDIR /ui
COPY ui/package.json ui/bun.lock ui/bunfig.toml ui/tsconfig.json /ui/
RUN bun install --frozen-lockfile
COPY ui /ui
RUN bun run build

FROM rust:1.100-bookworm AS build
# the workspace's path dependency is ../transaction-rules-0.2: only what its build reads
# (its manifest, its sources, and GUIDE.md, which its docs include), not its target directory
COPY --from=engine Cargo.toml GUIDE.md /src/transaction-rules-0.2/
COPY --from=engine src /src/transaction-rules-0.2/src
COPY . /src/hptp-ledger
WORKDIR /src/hptp-ledger
# `--features telemetry/pprof` builds in the opt-in flame graph endpoint (served only with PPROF=1).
# the registry and target directory are build caches: a source change rebuilds only the
# workspace's own crates. COPY keeps the context's file times, which can be older than the
# artifacts in the target cache: cargo would call the copied sources fresh and ship stale
# binaries. So touch every source cargo compiles (the workspace and the engine) first, and
# fail the build if a binary lacks a role (a stale `hptp-ledger` has no new roles).
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/hptp-ledger/target \
    find crates harness /src/transaction-rules-0.2 \
         \( -name '*.rs' -o -name Cargo.toml -o -name build.rs \) -exec touch {} + \
    && cargo build --release --locked --bins --features telemetry/pprof \
    && roles="$(target/release/hptp help 2>&1)" \
    && svc="$(target/release/hptp-ledger nope 2>&1 || true)" \
    && for r in all migrate api worker sweep; do \
         echo "$roles" | grep -qw "$r" && echo "$svc" | grep -qw "$r" \
           || { echo "stale build: role '$r' missing from hptp help or hptp-ledger" >&2; exit 1; }; \
       done \
    && for b in hptp hptp-ledger hptp-archiver hptp-gl hptp-readstore hptp-recon hptp-load; do \
         cp "target/release/$b" /usr/local/bin/; \
       done

FROM debian:bookworm-slim
# ca-certificates: TLS to object storage and brokers outside the stack; tzdata: jiff reads the time zones of transits from /usr/share/zoneinfo
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl tzdata \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 ledger
COPY --from=build /usr/local/bin/hptp /usr/local/bin/hptp-ledger /usr/local/bin/hptp-archiver \
     /usr/local/bin/hptp-gl /usr/local/bin/hptp-readstore /usr/local/bin/hptp-recon \
     /usr/local/bin/hptp-load /usr/local/bin/
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins/docker-compose \
     /usr/local/libexec/docker/cli-plugins/docker-compose
COPY products /app/products
COPY --from=ui /ui/dist /app/ui
WORKDIR /app
ENV PRODUCT_PATH=/app/products/everyday_savings.v2.json \
    HPTP_UI_DIR=/app/ui \
    COMMAND_ADDR=0.0.0.0:8080 \
    OPERATOR_ADDR=0.0.0.0:8081
EXPOSE 8080 8081 8082
USER ledger
# The commit built (CI: github.sha; `make up`/`make build`: the clone's HEAD). Last, so a new
# commit rebuilds only these layers.
ARG GIT_SHA=unknown
ENV HPTP_IMAGE_COMMIT=$GIT_SHA
LABEL org.opencontainers.image.revision=$GIT_SHA
ENTRYPOINT ["hptp"]
CMD ["help"]
