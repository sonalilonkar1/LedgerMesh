# Local development

## Install the core service dependencies

```bash
uv sync --python 3.12
```

## Run quality checks

```bash
make check
```

Run a single service's health tests while developing:

| Service | Test command |
|---|---|
| Coordinator | `uv run pytest services/coordinator/tests -q` |
| Wallet | `uv run pytest services/wallet/tests -q` |
| Catalog | `uv run pytest services/catalog/tests -q` |
| Audit Ledger | `uv run pytest services/audit_ledger/tests -q` |
| Identity | `uv run pytest services/identity/tests -q` |

## Run the complete local stack

Docker Desktop must be running.

```bash
make infra-up
make infra-status
make infra-smoke
```

A fresh stack has no users or rewards. Load the deterministic seed data, and
create the Kafka topics before starting any Saga worker:

```bash
LEDGERMESH_ENV=local make db-seed
uv run ledgermesh-topics
```

When something does not start, see [the operations runbook](runbooks/README.md).

Stop the stack while preserving its named volumes:

```bash
make infra-down
```

For ports, credentials, volume behavior, configuration overrides, and troubleshooting, see [the infrastructure guide](../infra/README.md).

The hosted staging stack can also run locally with `make staging-images-local staging-local-up`; see [the staging runbook](deployment/staging.md#14-local-validation).

The hosted smoke suite (`make hosted-smoke`, LM-050) runs only against an environment named in `LEDGERMESH_HOSTED_BASE_URL`; see [tests/hosted/README.md](../tests/hosted/README.md).

Each service applies its database migrations when its container starts. For schemas, safety constraints, `make db-upgrade` / `db-reset` and the migration tests, see [the database guide](database.md).

The Wallet Service's balance, deduction, and refund endpoints are documented in
[the Wallet service guide](../services/wallet/README.md). They require the Wallet
database; use the complete local stack or set `WALLET_DATABASE_URL` when running
Wallet directly.

The Catalog Service's reward, reservation, release, and fulfillment endpoints
are documented in [the Catalog service guide](../services/catalog/README.md).
They require the Catalog database; use the complete local stack or set
`CATALOG_DATABASE_URL` when running Catalog directly.

The Audit Ledger's immutable append and transaction timeline endpoints are
documented in [the Audit Ledger service guide](../services/audit_ledger/README.md).
They require the Audit Ledger database; use the complete local stack or set
`AUDIT_LEDGER_DATABASE_URL` when running the service directly.

The Coordinator's idempotent redemption and durable transition endpoints are
documented in [the Coordinator service guide](../services/coordinator/README.md).
They require the Coordinator database; use the complete local stack or set
`COORDINATOR_DATABASE_URL` when running the service directly.

Sign-in by email (LM-052) is served by the Identity Service and documented in
[the authentication guide](authentication.md). Locally, sign-in emails go to
Mailpit: `make mail-ui` prints the inbox URL, and `make identity-e2e` runs the
whole flow against the running stack.

## Run one service without Compose

| Service | Command | Default port |
|---|---|---:|
| Coordinator | `make run-coordinator` | 8000 |
| Wallet | `make run-wallet` | 8001 |
| Catalog | `make run-catalog` | 8002 |
| Audit Ledger | `make run-ledger` | 8003 |
| Identity | `make run-identity` | 8005 |

`make infra-up` already runs these services in containers on the same ports, so
stop the one you want to run from source first, for example
`docker compose -f infra/compose.yaml stop coordinator`. The targets connect to
the Compose databases on their host ports (54321 to 54325) and to the other APIs
on `localhost`; set the service's `*_DATABASE_URL` to use another database.

These targets use `--reload`, so they are for local development only: they default to
`LEDGERMESH_ENV=local` and refuse any other value. With `local` (or `test`), internal
routes and the API docs at `/docs` are available; anywhere else they answer `404`. See
[the security guide](security.md).

Verify a running service:

```bash
curl http://localhost:8000/health
```

Expected response:

```json
{"status":"ok","service":"coordinator"}
```

## Messaging-library tests

The messaging library retains its independent test environment:

```bash
cd libs/messaging
docker compose -f docker-compose.test.yml up -d --wait
uv sync --python 3.12 --locked
uv run pytest
docker compose -f docker-compose.test.yml down -v
```

