# The deployed stack for the load harness (deploy/stack) and its runs. Plain POSIX make.
# Everything runs from the image ghcr.io/freesidenomad/hptp-ledger: only Docker is needed.
#   make up         the stack and its `load` service: the UI and its control API on
#                   http://127.0.0.1:8090/
#   make metrics    the stack with the `metrics` profile (Prometheus on 127.0.0.1:9090)
#   make preflight  the Kafka broker and topic settings (hptp-load in the image)
#   make smoke      preflight, then the smoke profile on the stack (about 5 minutes, no faults)
#   make soak       preflight, then the soak profile (over half an hour, every fault)
#   make down       the stack and `load` removed, with their volumes
# HOST_LOAD=1 runs hptp-load on this machine instead (built with cargo).
.POSIX:

# The ledger's product: a caller's PRODUCT_PATH never leaks into the stack; give
# STACK_PRODUCT_PATH (a path inside the container) to start it with another product.
STACK_PRODUCT_PATH = /app/products/everyday_savings.v2.json
# HPTP_REPO_DIR: the clone, mounted at this same path in the `load` container. The clone's HEAD
# goes to the image build (GIT_SHA, baked in as HPTP_IMAGE_COMMIT) and to the load containers
# (HPTP_CLONE_COMMIT): each run records both.
CLONE_COMMIT = $$(git rev-parse HEAD 2>/dev/null || echo unknown)
COMPOSE = env PRODUCT_PATH="$(STACK_PRODUCT_PATH)" HPTP_REPO_DIR="$(CURDIR)" \
	GIT_SHA="$(CLONE_COMMIT)" HPTP_CLONE_COMMIT="$(CLONE_COMMIT)" \
	docker compose -f deploy/stack/compose.yaml
# hptp-load in a one-off container of the `load` service: on the stack's network, the clone
# and the Docker socket mounted, runs written to the clone's runs/
# and, while the `metrics` profile runs (make metrics), told to name its override and profile in
# its own compose calls, so a fault's restart keeps the metrics on
METRICS_ON = $$(docker ps -q -f label=com.docker.compose.project=$${COMPOSE_PROJECT_NAME:-hptp-stack} \
	-f label=com.docker.compose.service=prometheus 2>/dev/null)
METRICS_RUN_ENV = $$([ -n "$(METRICS_ON)" ] && printf "%s " \
	-e COMPOSE_FILE=$(CURDIR)/deploy/stack/compose.yaml:$(CURDIR)/deploy/stack/metrics.compose.yaml \
	-e COMPOSE_PROFILES=metrics)
IMAGE_LOAD = $(COMPOSE) --profile load run --rm --no-deps -T $(METRICS_RUN_ENV) --entrypoint hptp-load load
# HOST_LOAD=1: hptp-load (serve, preflight, run) on this machine, built with cargo
HOST_LOAD =
HOST_LOAD_BIN = target/release/hptp-load
SERVE_ADDR = 127.0.0.1:8090
PIDFILE = runs/hptp-load-serve.pid
SERVE_LOG = runs/hptp-load-serve.log
# `make smoke PROFILE=...` runs another profile file the same way (a path in the clone)
PROFILE = harness/profiles/smoke.toml
# `make up` builds the image when the engine (../transaction-rules-0.2) is beside the clone,
# and otherwise uses the image as pulled; `make up UP_FLAGS=--no-build` never builds
UP_FLAGS = $$(if [ -d ../transaction-rules-0.2 ]; then echo --build; else echo --no-build; fi)
# HOST_LOAD=1: the UI as built in this clone (cd ui && bun run build), when it is there
HOST_UI_DIR = ui/dist

help:
	@echo "make up         start deploy/stack and its load service, and print the UI's URL"
	@echo "                (http://$(SERVE_ADDR)/, the control API on the same address); builds"
	@echo "                the image only when ../transaction-rules-0.2 exists, else uses the"
	@echo "                pulled image"
	@echo "make metrics    deploy/stack/metrics-up: the stack (and load) with the metrics"
	@echo "                profile; prints Prometheus's address (http://127.0.0.1:9090)"
	@echo "                (Prometheus on 127.0.0.1:PROMETHEUS_PORT, default 9090)"
	@echo "                COMPOSE_PROJECT_NAME (default hptp-stack) names the compose project of"
	@echo "                every target: a second stack needs its own project and ports"
	@echo "make down       docker compose --profile load down -v: the stack and load removed"
	@echo "                (always stop with make down: a plain compose down leaves load running)"
	@echo "make preflight  hptp-load preflight in the image: the Kafka broker and topic settings"
	@echo "make smoke      make preflight, then hptp-load run harness/profiles/smoke.toml in"
	@echo "                the image (about 5 minutes, no faults; PROFILE=<file> runs another)"
	@echo "make soak       make preflight, then harness/profiles/soak.toml (every fault; long)"
	@echo "make build      build the image (needs ../transaction-rules-0.2)"
	@echo "make clean      scripts/docker-cleanup.sh --force"
	@echo "make test       cargo test --workspace (needs Rust)"
	@echo "HOST_LOAD=1     hptp-load on this machine instead of the image (cargo build --release)"

up:
	@if [ "$(HOST_LOAD)" = 1 ]; then \
		cargo build --release -p harness --bin hptp-load || exit 1; \
		echo "docker compose -f deploy/stack/compose.yaml up -d $(UP_FLAGS)"; $(COMPOSE) up -d $(UP_FLAGS); \
	else \
		echo "docker compose -f deploy/stack/compose.yaml --profile load up -d $(UP_FLAGS)"; $(COMPOSE) --profile load up -d $(UP_FLAGS); \
	fi
	@echo "waiting for migrate's and init's exit and api's and sweep's health"
	@for one in migrate init; do \
		i=0; until [ "$$($(COMPOSE) ps -a --format '{{.State}} {{.ExitCode}}' $$one)" = "exited 0" ]; do \
			case "$$($(COMPOSE) ps -a --format '{{.State}}' $$one)" in exited) \
				echo "$$one failed: docker compose -f deploy/stack/compose.yaml logs $$one"; exit 1;; esac; \
			i=$$((i + 1)); [ $$i -lt 300 ] || { echo "$$one did not finish"; exit 1; }; sleep 1; \
		done; \
	done
	@for svc in api sweep; do \
		i=0; until [ "$$(docker inspect --format '{{.State.Health.Status}}' $$($(COMPOSE) ps -q $$svc) 2>/dev/null)" = healthy ]; do \
			i=$$((i + 1)); [ $$i -lt 300 ] || { echo "$$svc is not healthy"; exit 1; }; sleep 1; \
		done; \
	done
	@mkdir -p runs
	@if [ "$(HOST_LOAD)" = 1 ]; then \
		if [ -f "$(PIDFILE)" ] && kill -0 "$$(cat "$(PIDFILE)")" 2>/dev/null; then \
			echo "the control API runs already (pid $$(cat "$(PIDFILE)"))"; \
		else \
			ui=; [ -f "$(HOST_UI_DIR)/index.html" ] && ui="--ui-dir $(HOST_UI_DIR)"; \
			env -u PRODUCT_PATH nohup "$(HOST_LOAD_BIN)" serve --stack deployed --addr $(SERVE_ADDR) $$ui > "$(SERVE_LOG)" 2>&1 & \
			echo $$! > "$(PIDFILE)"; \
		fi; \
		if [ -f "$(HOST_UI_DIR)/index.html" ]; then \
			echo "the stack is up; the UI on http://$(SERVE_ADDR)/ (log: $(SERVE_LOG))"; \
		else \
			echo "the stack is up; the control API on http://$(SERVE_ADDR) (no $(HOST_UI_DIR): no UI; log: $(SERVE_LOG))"; \
		fi; \
	else \
		i=0; until [ "$$(docker inspect --format '{{.State.Health.Status}}' $$($(COMPOSE) --profile load ps -q load) 2>/dev/null)" = healthy ]; do \
			i=$$((i + 1)); [ $$i -lt 60 ] || { echo "load is not healthy: docker compose -f deploy/stack/compose.yaml --profile load logs load"; exit 1; }; sleep 1; \
		done; \
		echo "the stack is up; the UI on http://$(SERVE_ADDR)/"; \
	fi

# The stack with the `metrics` profile (deploy/stack/METRICS.md), and `load` unless HOST_LOAD=1:
# run after `make up` (or instead of it); the ledger's roles and the consumers restart with their
# /metrics.
metrics:
	@if [ "$(HOST_LOAD)" = 1 ]; then with_load=0; else with_load=1; fi; \
	env PRODUCT_PATH="$(STACK_PRODUCT_PATH)" HPTP_REPO_DIR="$(CURDIR)" \
		GIT_SHA="$(CLONE_COMMIT)" HPTP_CLONE_COMMIT="$(CLONE_COMMIT)" \
		METRICS_WITH_LOAD=$$with_load METRICS_UP_FLAGS="$(UP_FLAGS)" deploy/stack/metrics-up
	@if [ "$(HOST_LOAD)" != 1 ]; then \
		echo "the UI on http://$(SERVE_ADDR)/"; \
	elif [ -f "$(PIDFILE)" ] && kill -0 "$$(cat "$(PIDFILE)")" 2>/dev/null && [ -f "$(HOST_UI_DIR)/index.html" ]; then \
		echo "the UI on http://$(SERVE_ADDR)/ (hptp-load on this machine, started by make up)"; \
	else \
		echo "no UI: HOST_LOAD=1 serves it from hptp-load on this machine (make up HOST_LOAD=1, with $(HOST_UI_DIR) built)"; \
	fi

down:
	@if [ -f "$(PIDFILE)" ]; then kill "$$(cat "$(PIDFILE)")" 2>/dev/null || true; rm -f "$(PIDFILE)"; fi
	$(COMPOSE) --profile load down -v --remove-orphans

# preflight, smoke and soak need a stack: its ledger's api running
stack-up:
	@[ -n "$$($(COMPOSE) ps --status running -q api 2>/dev/null)" ] || \
		{ echo "the stack is not up: run \`make up\` first"; exit 1; }

preflight: stack-up
	@if [ "$(HOST_LOAD)" = 1 ]; then \
		cargo build --release -p harness --bin hptp-load && env -u PRODUCT_PATH "$(HOST_LOAD_BIN)" preflight; \
	else \
		$(IMAGE_LOAD) preflight; \
	fi

smoke: stack-up preflight
	@if [ "$(HOST_LOAD)" = 1 ]; then \
		env -u PRODUCT_PATH "$(HOST_LOAD_BIN)" run "$(PROFILE)"; \
	else \
		$(IMAGE_LOAD) run "$(PROFILE)"; \
	fi

soak: stack-up preflight
	@if [ "$(HOST_LOAD)" = 1 ]; then \
		env -u PRODUCT_PATH "$(HOST_LOAD_BIN)" run harness/profiles/soak.toml; \
	else \
		$(IMAGE_LOAD) run harness/profiles/soak.toml; \
	fi

# the image, built through the service that carries its `build:` (api)
build:
	$(COMPOSE) build api

clean:
	scripts/docker-cleanup.sh --force

test:
	cargo test --workspace

.PHONY: help up metrics down stack-up preflight smoke soak build clean test
