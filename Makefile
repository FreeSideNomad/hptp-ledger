# The deployed stack for the load harness (deploy/stack) and its runs. Plain POSIX make.
#   make up         the stack, then the control API (hptp-load serve) in the background
#   make preflight  the Kafka broker and topic settings
#   make smoke      preflight, then the smoke profile on the stack (a few minutes, no faults)
#   make soak       preflight, then the soak profile (over half an hour, every fault)
#   make down       the control API stopped, and the stack removed with its volumes
.POSIX:

# The ledger's product: a caller's PRODUCT_PATH never leaks into the stack; give
# STACK_PRODUCT_PATH (a path inside the container) to start it with another product.
STACK_PRODUCT_PATH = /app/products/everyday_savings.v2.json
COMPOSE = env PRODUCT_PATH=$(STACK_PRODUCT_PATH) docker compose -f deploy/stack/compose.yaml
HPTP_LOAD = target/release/hptp-load
SERVE_ADDR = 127.0.0.1:8090
PIDFILE = runs/hptp-load-serve.pid
SERVE_LOG = runs/hptp-load-serve.log
# `make smoke PROFILE=...` runs another profile file the same way
PROFILE = harness/profiles/smoke.toml
# `make up UP_FLAGS=` uses the image as pulled or built before, without building it again
UP_FLAGS = --build

help:
	@echo "make up         start deploy/stack (builds the image), wait for the ledger and init,"
	@echo "                then start hptp-load serve --stack deployed in the background"
	@echo "make down       stop the control API, then docker compose down -v"
	@echo "make preflight  hptp-load preflight: the Kafka broker and topic settings"
	@echo "make smoke      make preflight, then hptp-load run harness/profiles/smoke.toml"
	@echo "                (a few minutes, no faults; PROFILE=<file> runs another profile)"
	@echo "make soak       make preflight, then harness/profiles/soak.toml (every fault; long)"
	@echo "make clean      scripts/docker-cleanup.sh --force"
	@echo "make test       cargo test --workspace"
	@echo "make help       this list"

$(HPTP_LOAD): FORCE
	cargo build --release -p harness --bin hptp-load

up: $(HPTP_LOAD)
	$(COMPOSE) up -d $(UP_FLAGS)
	@echo "waiting for the ledger's health and init's exit"
	@i=0; until [ "$$($(COMPOSE) ps -a --format '{{.State}} {{.ExitCode}}' init)" = "exited 0" ]; do \
		case "$$($(COMPOSE) ps -a --format '{{.State}}' init)" in exited) \
			echo "init failed: $(COMPOSE) logs init"; exit 1;; esac; \
		i=$$((i + 1)); [ $$i -lt 300 ] || { echo "init did not finish"; exit 1; }; sleep 1; \
	done
	@i=0; until [ "$$(docker inspect --format '{{.State.Health.Status}}' $$($(COMPOSE) ps -q ledger))" = healthy ]; do \
		i=$$((i + 1)); [ $$i -lt 300 ] || { echo "the ledger is not healthy"; exit 1; }; sleep 1; \
	done
	@mkdir -p runs
	@if [ -f $(PIDFILE) ] && kill -0 "$$(cat $(PIDFILE))" 2>/dev/null; then \
		echo "the control API runs already (pid $$(cat $(PIDFILE)))"; \
	else \
		env -u PRODUCT_PATH nohup $(HPTP_LOAD) serve --stack deployed --addr $(SERVE_ADDR) > $(SERVE_LOG) 2>&1 & \
		echo $$! > $(PIDFILE); \
	fi
	@echo "the stack is up; the control API on http://$(SERVE_ADDR) (log: $(SERVE_LOG))"

down:
	@if [ -f $(PIDFILE) ]; then kill "$$(cat $(PIDFILE))" 2>/dev/null || true; rm -f $(PIDFILE); fi
	$(COMPOSE) down -v --remove-orphans

preflight: $(HPTP_LOAD)
	env -u PRODUCT_PATH $(HPTP_LOAD) preflight

smoke: preflight
	env -u PRODUCT_PATH $(HPTP_LOAD) run $(PROFILE)

soak: preflight
	env -u PRODUCT_PATH $(HPTP_LOAD) run harness/profiles/soak.toml

clean:
	scripts/docker-cleanup.sh --force

test:
	cargo test --workspace

FORCE:

.PHONY: help up down preflight smoke soak clean test FORCE
