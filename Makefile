.PHONY: install format lint test check contracts-check contracts-compat run-coordinator run-coordinator-saga run-lab run-wallet run-wallet-saga run-catalog run-catalog-saga run-ledger run-audit-consumer infra-up infra-status infra-smoke infra-logs infra-down infra-reset db-upgrade db-downgrade db-reset db-test test-2pc test-2pc-integration db-seed db-baseline db-prepared-list db-prepared-clean images-build images-check staging-images-local staging-local-env staging-local-up staging-local-verify staging-local-logs staging-local-down staging-local-reset staging-provision-dry-run metrics-invariants metrics-ops alerts-check staging-monitoring-sync metrics-open etcd-smoke etcd-minority-smoke k8s-up k8s-smoke k8s-down experiment-matrix security-scan security-deps security-secrets security-images run-identity identity-e2e mail-ui staging-local-deploy staging-local-promote staging-local-rollback staging-local-status staging-local-fixtures hosted-smoke report report-figures report-clean

COMPOSE_FILE ?= infra/compose.yaml
COMPOSE := docker compose -f $(COMPOSE_FILE)
BASE_REF ?= origin/main

install:
	uv sync --python 3.12

format:
	uv run ruff format services libs/contracts infra/scripts infra/staging tests
	uv run ruff check --fix services libs/contracts infra/scripts infra/staging tests

lint:
	uv run ruff format --check services libs/contracts infra/scripts infra/staging tests
	uv run ruff check services libs/contracts infra/scripts infra/staging tests

test:
	uv run pytest services libs/contracts/tests tests -q

contracts-check:
	uv run ruff format --check libs/contracts
	uv run ruff check libs/contracts
	uv run pytest libs/contracts/tests -q
	$(MAKE) contracts-compat BASE_REF=$(BASE_REF)

contracts-compat:
	PYTHONPATH=libs/contracts/src uv run python -m ledgermesh_contracts.compatibility --base-ref $(BASE_REF)

check: lint test

# Security scans (LM-042, docs/security.md). security-scan is what CI runs:
#   security-deps     pip-audit over both uv lockfiles (needs network)
#   security-secrets  gitleaks over every commit on every ref, or SCAN_RANGE=a..b (needs Docker)
#   security-images   build the images, then Trivy with the CI policy (needs Docker)
security-scan: security-deps security-secrets

security-deps:
	bash infra/scripts/dependency_audit.sh

security-secrets:
	bash infra/scripts/secret_scan.sh

# Local development only (LM-042): --reload and the Compose database password
# are refused anywhere but LEDGERMESH_ENV=local or test, which these default to.
# By default they reach the Compose databases and APIs on their host ports
# (make infra-up); set any *_DATABASE_URL or *_URL to point elsewhere.
LOCAL_ENV = LEDGERMESH_ENV=$${LEDGERMESH_ENV:-local}
REQUIRE_LOCAL = @case "$${LEDGERMESH_ENV:-local}" in local|test) ;; \
	*) echo "run-* targets are for local development; LEDGERMESH_ENV=$$LEDGERMESH_ENV" >&2; exit 1;; esac

run-coordinator:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) COORDINATOR_DATABASE_URL=$${COORDINATOR_DATABASE_URL:-postgresql+psycopg://coordinator:ledgermesh_dev@localhost:54321/coordinator} \
	  WALLET_URL=$${WALLET_URL:-http://localhost:8001} CATALOG_URL=$${CATALOG_URL:-http://localhost:8002} \
	  COORDINATOR_RECOVERY_ENABLED=$${COORDINATOR_RECOVERY_ENABLED:-true} \
	  uv run uvicorn services.coordinator.app.main:app --reload --port 8000

# LM-058: the failure scenario lab against the local stack. Both Coordinators
# need `--profile leadership-demo`; the Saga workers and `make
# metrics-invariants` should be running. Point a local web app at it with
# LAB_URL=http://localhost:8090.
run-lab:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) KAFKA_BOOTSTRAP_SERVERS=$${KAFKA_BOOTSTRAP_SERVERS:-localhost:29092} \
	  LAB_COORDINATOR_URLS=$${LAB_COORDINATOR_URLS:-coordinator=http://localhost:8000,coordinator-b=http://localhost:8004} \
	  WALLET_URL=$${WALLET_URL:-http://localhost:8001} CATALOG_URL=$${CATALOG_URL:-http://localhost:8002} \
	  LAB_INVARIANTS_URL=$${LAB_INVARIANTS_URL:-http://localhost:9105/metrics} \
	  uv run uvicorn services.lab.app.main:app --port 8090

run-coordinator-saga:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) COORDINATOR_DATABASE_URL=$${COORDINATOR_DATABASE_URL:-postgresql+psycopg://coordinator:ledgermesh_dev@localhost:54321/coordinator} \
	  CATALOG_URL=$${CATALOG_URL:-http://localhost:8002} \
	  uv run python -m services.coordinator.app.saga_worker

run-wallet:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) WALLET_DATABASE_URL=$${WALLET_DATABASE_URL:-postgresql+psycopg://wallet:ledgermesh_dev@localhost:54322/wallet} \
	  uv run uvicorn services.wallet.app.main:app --reload --port 8001

run-wallet-saga:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) WALLET_DATABASE_URL=$${WALLET_DATABASE_URL:-postgresql+psycopg://wallet:ledgermesh_dev@localhost:54322/wallet} \
	  uv run python -m services.wallet.app.saga_worker

run-catalog:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) CATALOG_DATABASE_URL=$${CATALOG_DATABASE_URL:-postgresql+psycopg://catalog:ledgermesh_dev@localhost:54323/catalog} \
	  uv run uvicorn services.catalog.app.main:app --reload --port 8002

run-catalog-saga:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) CATALOG_DATABASE_URL=$${CATALOG_DATABASE_URL:-postgresql+psycopg://catalog:ledgermesh_dev@localhost:54323/catalog} \
	  uv run python -m services.catalog.app.saga_worker

run-ledger:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) AUDIT_LEDGER_DATABASE_URL=$${AUDIT_LEDGER_DATABASE_URL:-postgresql+psycopg://audit_ledger:ledgermesh_dev@localhost:54324/audit_ledger} \
	  uv run uvicorn services.audit_ledger.app.main:app --reload --port 8003

run-audit-consumer:
	$(REQUIRE_LOCAL)
	$(LOCAL_ENV) AUDIT_LEDGER_DATABASE_URL=$${AUDIT_LEDGER_DATABASE_URL:-postgresql+psycopg://audit_ledger:ledgermesh_dev@localhost:54324/audit_ledger} \
	  uv run python -m services.audit_ledger.app.event_worker

# Passwordless sign-in (LM-052). Needs identity-db and mailpit from infra-up.
run-identity:
	LEDGERMESH_ENV=$${LEDGERMESH_ENV:-local} \
	  IDENTITY_DATABASE_URL=$${IDENTITY_DATABASE_URL:-postgresql+psycopg://identity:ledgermesh_dev@localhost:54325/identity} \
	  IDENTITY_SMTP_HOST=$${IDENTITY_SMTP_HOST:-localhost} \
	  uv run uvicorn services.identity.app.main:app --reload --port 8005

# End-to-end sign-in through the real service and Mailpit's API.
identity-e2e:
	IDENTITY_E2E_BASE_URL=$${IDENTITY_E2E_BASE_URL:-http://localhost:8005} \
	  MAILPIT_API_URL=$${MAILPIT_API_URL:-http://localhost:8025} \
	  uv run pytest services/identity/tests/test_mailpit_flow.py -q

mail-ui:
	@echo "Mailpit inbox: http://localhost:$${MAILPIT_UI_PORT:-8025}"

infra-up:
	$(COMPOSE) up --build -d --wait

infra-status:
	$(COMPOSE) ps

infra-smoke:
	bash infra/scripts/smoke-test.sh

# Check that all three etcd members are healthy and joined to one cluster.
etcd-smoke:
	bash infra/scripts/etcd-smoke.sh

# LM-040: isolate the active Coordinator and verify fail-closed leadership.
etcd-minority-smoke:
	bash infra/scripts/etcd-minority-smoke.sh

infra-logs:
	$(COMPOSE) logs --follow --tail=200

infra-down:
	$(COMPOSE) down --remove-orphans

infra-reset:
	$(COMPOSE) down --volumes --remove-orphans

# Metrics (LM-034). Prometheus and Grafana start with infra-up. The invariant
# exporter runs on the host and checks the four Compose databases.
metrics-invariants:
	uv run python -m infra.scripts.invariant_exporter

metrics-ops:
	uv run python -m infra.scripts.ops_exporter

# Validates the alert rules and Alertmanager config and runs the rule unit tests.
alerts-check:
	bash infra/scripts/alerts_check.sh

# Refresh the copies of the alert rules and exporters under infra/staging/monitoring.
staging-monitoring-sync:
	bash infra/scripts/sync_staging_monitoring.sh

metrics-open:
	@echo "Grafana:    http://localhost:$${GRAFANA_PORT:-3000}/d/ledgermesh-comparison"
	@echo "Prometheus: http://localhost:$${PROMETHEUS_PORT:-9090}/targets"

# LM-036. Requires the LM-035 tests/load harness and a local stack.
experiment-matrix:
	LEDGERMESH_ENV=$${LEDGERMESH_ENV:-local} uv run python -m tests.experiments.run_matrix

# Database migrations (LM-005). They target the Compose databases on their host
# ports; pass SERVICES="wallet catalog" to limit them. Rolling back deletes data,
# so it only runs when LEDGERMESH_ENV is explicitly local or test.
SERVICES ?=

db-upgrade:
	uv run python infra/scripts/db.py upgrade $(SERVICES)

# Destructive: the caller must say so explicitly, e.g. LEDGERMESH_ENV=local make db-reset.
# There is deliberately no default, so a URL override can never be reset by accident.
db-downgrade:
	uv run python infra/scripts/db.py downgrade $(SERVICES)

db-reset:
	uv run python infra/scripts/db.py reset $(SERVICES)

db-test:
	uv run pytest tests/db -q

# LM-017 uses four isolated databases and real PostgreSQL prepared transactions.
test-2pc-integration:
	mkdir -p artifacts
	uv run pytest tests/integration -q \
		--junitxml=artifacts/2pc-integration.xml

# Deterministic seed data (LM-006). Both change data, so both need an explicit
# LEDGERMESH_ENV=local or test, e.g. LEDGERMESH_ENV=local make db-baseline.
#   db-seed      write the baseline users and rewards (repeatable)
#   db-baseline  wipe every service database, migrate it, then seed it
db-seed:
	uv run python -m infra.scripts.seed seed $(SERVICES)

db-baseline:
	uv run python -m infra.scripts.seed baseline $(SERVICES)

# PostgreSQL prepared-transaction operations (LM-012). Listing is read-only.
# Cleanup rolls back unresolved transactions and therefore requires the same
# explicit local/test guard as the destructive migration targets.
db-prepared-list:
	uv run python -m infra.scripts.prepared_transactions list $(SERVICES)

db-prepared-clean:
	uv run python -m infra.scripts.prepared_transactions cleanup $(SERVICES)

# Production service images (LM-047). Builds the same images CI publishes,
# tagged locally with the current commit, then runs the image checks.
IMAGE_REVISION ?= $(shell git rev-parse HEAD 2>/dev/null || echo unknown)

images-build:
	for spec in coordinator:coordinator:8000 wallet:wallet:8001 catalog:catalog:8002 audit_ledger:audit-ledger:8003; do \
	  service=$${spec%%:*}; rest=$${spec#*:}; name=$${rest%%:*}; port=$${rest#*:}; \
	  docker build -f infra/Dockerfile.service \
	    --build-arg SERVICE=$$service --build-arg SERVICE_NAME=$$name --build-arg PORT=$$port \
	    --build-arg LEDGERMESH_REVISION=$(IMAGE_REVISION) \
	    -t ledgermesh-$$name:$(IMAGE_REVISION) . || exit 1; \
	done

security-images: images-build
	for name in coordinator wallet catalog audit-ledger; do \
	  bash infra/scripts/image_scan.sh ledgermesh-$$name:$(IMAGE_REVISION) || exit 1; \
	done

images-check: images-build
	for spec in coordinator:8000 wallet:8001 catalog:8002 audit-ledger:8003; do \
	  name=$${spec%%:*}; port=$${spec#*:}; \
	  bash infra/scripts/check_image.sh ledgermesh-$$name:$(IMAGE_REVISION) $$name $$port || exit 1; \
	done


# Hosted staging (LM-048). See docs/deployment/staging.md.
# The staging stack (infra/staging/compose.yaml) runs the published GHCR images.
# Locally, staging-images-local builds them natively from this checkout and tags
# them with the GHCR names, and Caddy uses its own local CA (`tls internal`).
#   cp infra/staging/.env.local.example infra/staging/.env.local
#   make staging-images-local staging-local-up
STAGING_PROJECT ?= ledgermesh-staging-local
STAGING_DATA_DIR ?= $(CURDIR)/artifacts/staging/data
STAGING_ENV_FILE ?= $(CURDIR)/artifacts/staging/staging.env
STAGING_LOCAL_SOURCE ?= infra/staging/.env.local
STAGING_STACK = bash infra/staging/stack.sh --env-file $(STAGING_ENV_FILE) \
	--data-dir $(STAGING_DATA_DIR) --project-name $(STAGING_PROJECT)

staging-images-local: images-build
	for name in coordinator wallet catalog audit-ledger; do \
	  docker tag ledgermesh-$$name:$(IMAGE_REVISION) \
	    ghcr.io/sonalilonkar1/ledgermesh-$$name:$(IMAGE_REVISION) || exit 1; \
	done

staging-local-env:
	bash infra/staging/render-env.sh --source file:$(STAGING_LOCAL_SOURCE) --out $(STAGING_ENV_FILE)

staging-local-up: staging-local-env
	$(STAGING_STACK) --sha $(IMAGE_REVISION) up

staging-local-verify:
	$(STAGING_STACK) verify all

staging-local-logs:
	$(STAGING_STACK) logs --tail 200

staging-local-down:
	$(STAGING_STACK) down

# Destructive, local only: removes the local staging data directory.
staging-local-reset: staging-local-down
	rm -rf $(STAGING_DATA_DIR)

# Release-managed local deploys (LM-049): the same infra/staging/deploy.sh the
# VM runs, with images already tagged on this machine (staging-images-local)
# and release records under $(STAGING_DATA_DIR)/releases.
#   make staging-local-deploy [SHA=<40-hex>]   deploy and promote
#   make staging-local-rollback TARGET=previous|last-known-good|<sha>
STAGING_SHA ?= $(IMAGE_REVISION)
STAGING_TARGET ?= previous
STAGING_DEPLOY = bash infra/staging/deploy.sh --env-file $(STAGING_ENV_FILE) \
	--secrets-source file:$(STAGING_LOCAL_SOURCE) --image-source local \
	--data-dir $(STAGING_DATA_DIR) --project-name $(STAGING_PROJECT) \
	--current-link $(CURDIR)/artifacts/staging/current

staging-local-deploy:
	$(STAGING_DEPLOY) deploy $(STAGING_SHA) --actor local

staging-local-promote:
	$(STAGING_DEPLOY) promote $(STAGING_SHA) --actor local

staging-local-rollback:
	$(STAGING_DEPLOY) rollback $(STAGING_TARGET) --actor local

staging-local-status:
	$(STAGING_DEPLOY) status

# Hosted smoke suite (LM-050), see tests/hosted/README.md. It runs only against
# an environment named explicitly in LEDGERMESH_HOSTED_BASE_URL and talks only
# to that public URL. Per-run fixtures come first, e.g. locally:
#   make staging-local-fixtures RUN_ID=loc$$(date +%s)
#   LEDGERMESH_HOSTED_BASE_URL=https://localhost LEDGERMESH_HOSTED_RUN_ID=<id> \
#     LEDGERMESH_HOSTED_CA_BUNDLE=$(STAGING_DATA_DIR)/caddy/data/caddy/pki/authorities/local/root.crt \
#     make hosted-smoke
HOSTED_SMOKE_ARTIFACTS ?= artifacts/hosted-smoke

staging-local-fixtures:
	$(STAGING_STACK) fixtures $(RUN_ID)

hosted-smoke:
	@if [ -z "$$LEDGERMESH_HOSTED_BASE_URL" ]; then \
	  echo "hosted-smoke: set LEDGERMESH_HOSTED_BASE_URL=https://<host> to the environment to test; none is chosen by default" >&2; \
	  exit 2; \
	fi
	mkdir -p $(HOSTED_SMOKE_ARTIFACTS)
	LEDGERMESH_HOSTED_ARTIFACTS=$${LEDGERMESH_HOSTED_ARTIFACTS:-$(HOSTED_SMOKE_ARTIFACTS)} \
	  uv run pytest tests/hosted -v -rs -p no:cacheprovider \
	  --junitxml=$${LEDGERMESH_HOSTED_ARTIFACTS:-$(HOSTED_SMOKE_ARTIFACTS)}/junit.xml

# Prints every gcloud command `provision.sh up` would run, with placeholder
# billing account and emails; runs nothing.
staging-provision-dry-run:
	bash infra/staging/provision.sh up --dry-run \
	  --billing-account 000000-000000-000000 \
	  --acme-email ops@example.com --admin-member user:admin@example.com

# Kubernetes on a local kind cluster named lm041 (LM-041). The kubeconfig goes to
# /tmp/lm041.kubeconfig, so the default kubectl context is never changed.
# See infra/k8s/README.md.
k8s-up:
	bash infra/k8s/kind-up.sh

k8s-smoke:
	bash infra/k8s/smoke.sh

k8s-down:
	bash infra/k8s/kind-down.sh

# LM-054: IEEE-format project report (report/README.md). Needs a TeX Live
# install with IEEEtran and latexmk; the figures need matplotlib.
report:
	cd report && latexmk -pdf -interaction=nonstopmode -halt-on-error ledgermesh-report.tex

report-figures:
	uv run --with matplotlib python report/figures/make_figures.py

report-clean:
	cd report && latexmk -c ledgermesh-report.tex
