# LedgerMesh

LedgerMesh is a distributed rewards-redemption system for comparing **Two-Phase Commit (2PC)** and the **Saga pattern** under the same workloads and failure conditions.

A redemption spans independently owned Wallet, Rewards Catalog, Coordinator, and Audit Ledger services. The project focuses on transaction correctness during partial failures, duplicate or out-of-order messages, concurrent requests, retries, and service recovery.

All planned features, the 2PC versus Saga experiments and their analysis are
complete, and every commit on `main` is deployed to the hosted staging site
and checked by the hosted smoke suite. The final IEEE-format project report
(LM-054) is [`report/ledgermesh-report.pdf`](report/ledgermesh-report.pdf),
built from source with `make report`. The [documentation index](docs/README.md)
lists every guide.
The [known limitations](docs/limitations.md) page lists what LedgerMesh does
not do, and the status of every stretch goal.

## Project Documentation

Start with the [documentation index](docs/README.md). The most-used pages:

- [Architecture overview and sequence diagrams](docs/architecture/overview.md): the components, the 2PC and Saga flows, recovery, and leadership, as built
- [API and event reference](docs/api-and-events.md): every route, port, Kafka topic and event type
- [Project report (IEEE format, PDF)](report/ledgermesh-report.pdf): the final scholarly report; sources and build in [report/](report/README.md)
- [Experiments](docs/experiments/README.md): how to reproduce the 2PC versus Saga results, with commands and expected output
- [Operations runbook](docs/runbooks/README.md): troubleshooting and recovery
- [Known limitations and stretch status](docs/limitations.md)
- [Project Proposal](Project_Proposal.md): project motivation, business value, proposed architecture, technologies, experiments, and expected deliverables
- [ADR-001: Architecture Decisions and Correctness Invariants](docs/architecture/ADR-001-ledgermesh-architecture-and-correctness.md): canonical service boundaries, state models, recovery rules, message semantics, and correctness invariants
- [Local Development Guide](docs/development.md): setup, service commands, and testing instructions
- [ADR-002: Hosted Staging Environment](docs/architecture/ADR-002-hosted-staging.md): provider, architecture, cost estimate, and alternatives for staging
- [Hosted Staging Runbook](docs/deployment/staging.md): provisioning, automatic deployment and rollback, operations, recovery, and teardown of the staging environment. Staging URL: https://34-83-5-88.sslip.io
- [Hosted Smoke Suite](tests/hosted/README.md): end-to-end checks of a deployed environment through its public URL (`make hosted-smoke`), run after every staging deploy
- [Security and Operational Safeguards](docs/security.md): `LEDGERMESH_ENV`, internal-route protection, safe errors, and the dependency, secret, and container scan results
- [Contributing Guide](CONTRIBUTING.md): branch naming, commits, reviews, and pull-request expectations
- [Final demonstration](docs/demo/LM-044-demo-script.md): live demo sequence (guest demo, failure lab, Grafana and Jaeger on staging), roles, rehearsal checklist, and backup evidence

## Quickstart

On a fresh clone, this takes about ten minutes. The first image build is the
slowest part. You need the tools in [Prerequisites](#prerequisites): Git,
GNU Make, curl, Python 3.12, [uv](https://docs.astral.sh/uv/) and Docker
Desktop (or Docker Engine with Compose v2), running, with about 10 GB free for
images. On Windows, run every command from a WSL 2 shell.

```bash
git clone https://github.com/sonalilonkar1/LedgerMesh.git
cd LedgerMesh
uv sync --python 3.12                 # creates .venv; no manual activation needed

make infra-up                         # builds and starts Kafka, etcd, 5 PostgreSQL, the APIs, web, monitoring
make infra-smoke                      # expect: LedgerMesh infrastructure smoke test passed.
LEDGERMESH_ENV=local make db-seed     # demo users and rewards; a fresh stack has none
uv run ledgermesh-topics              # creates the 15 Kafka topics; once per fresh Kafka
```

Redeem with 2PC. `user-alice` starts with 10,000 points, and `reward-coffee`
costs 100:

```bash
curl -s -X POST localhost:8000/v1/redemptions \
  -H 'Idempotency-Key: try-2pc-1' -H 'Content-Type: application/json' \
  -d '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"two_phase_commit"}'
# -> 202 {"transaction_id":"…","status":"REQUESTED",…}
curl -s localhost:8000/v1/redemptions/<transaction_id>   # within ~5 s: "status":"COMMITTED"
curl -s localhost:8001/v1/wallets/user-alice             # "available_points":9900
```

Replace `<transaction_id>` with the `transaction_id` from the 202 response.
Each request needs its own `Idempotency-Key`: sending `try-2pc-1` again
returns the first redemption instead of creating a new one.

To redeem with a Saga, first start the three Saga workers and the audit
consumer, each in its own terminal from the repository root. They keep running
until you press Ctrl+C. A `GroupCoordinatorNotAvailableError` line in the
first seconds is normal while Kafka assigns the consumer group.

```bash
make run-coordinator-saga
make run-wallet-saga
make run-catalog-saga
make run-audit-consumer
```

Then, in another terminal, send the same request with
`"coordination_mode":"saga"` and a new `Idempotency-Key`:

```bash
curl -s -X POST localhost:8000/v1/redemptions \
  -H 'Idempotency-Key: try-saga-1' -H 'Content-Type: application/json' \
  -d '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"saga"}'
curl -s localhost:8000/v1/redemptions/<transaction_id>   # within a few seconds: "status":"COMPLETED"
```

On the way it passes through
`DEDUCTING_POINTS → POINTS_DEDUCTED → RESERVING_INVENTORY`. If it stays at
`REQUESTED`, check that the topics exist and the workers are running
([runbook](docs/runbooks/README.md#redemptions-do-not-finish)).

Open the web demo at http://localhost:8080 and click **Try Demo**.

If a port is already in use, move it with its variable, for example
`WEB_PORT=18080 make infra-up` (see [ports](docs/api-and-events.md#ports)).
For any other problem, see the [runbook](docs/runbooks/README.md#local-stack-does-not-start).
Stop the stack with `make infra-down`, which keeps the data, or
`make infra-reset`, which deletes it.

## Try the Demo

LedgerMesh has a public demo. No account, email or password is needed.

1. Open the staging site: **https://34-83-5-88.sslip.io**.
2. Click **Try Demo** (or go straight to https://34-83-5-88.sslip.io/demo). You get a temporary guest account with 1,000 demo points.
3. Choose how the redemption is coordinated: **Two-Phase Commit (2PC)** or **Saga**.
4. Redeem a reward and watch its status and timeline update until it finishes. Your redemptions are listed on the page.

The guest session lasts one hour and belongs to your browser only: other visitors cannot see your wallet or your redemptions. **End demo** finishes it early. To keep the demo fair, each session can make up to 20 redemptions.

**Failure scenario lab:** https://34-83-5-88.sslip.io/lab runs fixed failures against the live system (a duplicated or reordered Saga message, 20 redemptions racing for one balance with 2PC or Sagas, and a Coordinator failover) and shows the checks, the transactions and a fresh invariant check. Anyone can watch; starting a run needs the lab access code from the team. See [the web interface guide](docs/web.md#failure-scenario-lab-lm-058).

**Observability on staging:** Grafana (https://34-83-5-88.sslip.io/grafana/) with the 2PC versus Saga dashboard, and Jaeger (https://34-83-5-88.sslip.io/jaeger/) with the traces the lab links to, both behind the team's shared viewer login. See [staging §18](docs/deployment/staging.md#18-grafana-and-jaeger).

**Sign in (optional):** https://34-83-5-88.sslip.io/signin shows passwordless email sign-in. On staging the emails go to a private demo inbox, not to real mailboxes. See [the sign-in demo runbook](docs/runbooks/signin-demo.md).

**Run the demo locally:**

```bash
make infra-up
```

Then run `LEDGERMESH_ENV=local make db-seed` once to load the demo rewards, open http://localhost:8080 and click **Try Demo**. 2PC redemptions work straight away. Saga redemptions also need the Kafka topics (`uv run ledgermesh-topics`, once) and the Saga workers, each in its own terminal: `make run-coordinator-saga`, `make run-wallet-saga` and `make run-catalog-saga`. See [the web interface guide](docs/web.md) for how guest sessions work and their settings.

## Architecture Overview

LedgerMesh uses strict service ownership:

- **Redemption Coordinator** manages redemption workflow state and executes either 2PC or Saga.
- **Wallet Service** owns customer point balances, deductions, refunds, and Wallet idempotency records.
- **Rewards Catalog Service** owns reward inventory, reservations, releases, and Catalog idempotency records.
- **Audit Ledger Service** stores an append-only transaction history.
- **Identity Service** owns users, single-use sign-in link hashes, server-side sessions and the auth audit trail (LM-052); it is outside the redemption path.
- **Messaging Library** provides the shared Kafka envelope, publishing, inbox, and outbox infrastructure.

No service directly reads or modifies another service's database.

In the Saga workflow, commands identify work using `transaction_id` and `workflow_step`. Wallet and Catalog assign `aggregate_version` to events describing their own successful state changes. Database constraints, idempotency records, and optimistic concurrency control protect balances and inventory during concurrent transactions.

In the 2PC workflow, the Coordinator durably records COMMIT or ABORT before notifying participants. Audit events are delivered asynchronously through a transactional outbox, so an Audit Ledger outage cannot block or reverse the transaction decision.

The [architecture overview](docs/architecture/overview.md) has the component diagram, the redemption state machines, and sequence diagrams for 2PC (happy path, abort, crash recovery), Saga (happy path, compensation), retries and leadership, as implemented. The rules themselves are in ADR-001. Where the code differs from ADR-001, the overview says so.

## Repository Structure

```text
LedgerMesh/
├── .github/workflows/      CI, contracts, images, security, deploy/rollback staging, hosted smoke
├── docs/
│   ├── README.md           documentation index (start here)
│   ├── architecture/       ADR-001, ADR-002, architecture overview and sequence diagrams
│   ├── api-and-events.md   routes, ports, Kafka topics, event types
│   ├── deployment/         hosted staging runbook
│   ├── experiments/        LM-036 results, LM-037 analysis, how to reproduce
│   ├── runbooks/           troubleshooting and recovery, alert runbook
│   └── limitations.md      known limitations and stretch status
├── report/               IEEE-format project report (LaTeX sources, figures, built PDF)
├── infra/
│   ├── compose.yaml        the local stack
│   ├── k8s/                Kubernetes manifests (kind)
│   ├── staging/            hosted staging: provisioning, deploy agent, Caddy, monitoring
│   ├── prometheus/ alertmanager/ grafana/
│   └── scripts/            db, seed, smoke tests, exporters, scans
├── libs/
│   ├── contracts/          OpenAPI and event JSON schemas, compatibility checks
│   └── messaging/          envelope, Kafka publisher, inbox/outbox, retry and DLQ, topics, safeguards
├── services/
│   ├── coordinator/        2PC workflow and recovery, Saga state machine, leadership
│   ├── wallet/             balances; 2PC participant and Saga worker
│   ├── catalog/            rewards and inventory; 2PC participant and Saga worker
│   ├── audit_ledger/       append-only audit API and Kafka consumer
│   ├── identity/           passwordless sign-in (LM-052)
│   └── web/                landing page, guest demo, developer console
├── tests/                  db, integration and invariants, load harness, experiments, infra, hosted, security
├── CONTRIBUTING.md
├── Makefile
└── Project_Proposal.md
```

The root Python environment owns the core service scaffold and its unit tests. The messaging library maintains a separate `pyproject.toml`, lockfile, and integration-test environment under `libs/messaging`.

## Prerequisites

Install the following tools before starting:

- Git
- GNU Make (macOS: `xcode-select --install`; Debian/Ubuntu: `sudo apt install make`)
- curl
- Python 3.12 (`uv sync --python 3.12` downloads it if it is missing)
- [uv](https://docs.astral.sh/uv/)
- Docker Desktop with Docker Compose v2 (or Docker Engine with the Compose plugin), started before `make infra-up`, with about 10 GB free for images

On Windows, use WSL 2 with Docker Desktop's WSL integration turned on, and run
every command from the WSL shell: the Make targets and helper scripts use bash.

`uv` creates and manages the repository's `.venv` automatically. Manual virtual-environment creation or activation is not required.

No `.env` file or other configuration is needed for local development. The
Compose stack and the Make targets default to `LEDGERMESH_ENV=local` and the
local development database password. The ports and their override variables
are listed in [the API and event reference](docs/api-and-events.md#ports).

## Initial Setup

Clone the repository and install the core dependencies:

```bash
git clone https://github.com/sonalilonkar1/LedgerMesh.git
cd LedgerMesh
uv sync --python 3.12
```

Run all core formatting, linting, and unit-test checks:

```bash
make check
```

Expected result: Ruff reports no formatting or lint problems, and pytest ends with `N passed, M skipped`. Without the local stack, the database, Kafka and integration tests are skipped. With `make infra-up` running, most of them run too. On 2026-12-06, with the local stack running, it ended `1784 passed, 82 skipped` in about 4 minutes. The skipped tests include the hosted smoke suite, which runs only when `LEDGERMESH_HOSTED_BASE_URL` is set. Run the tests as a normal user: as root (for example inside a dev container), `tests/infra/test_staging_deploy_agent.py` fails, because the deploy agent deliberately refuses the `file://` test fixtures when it runs as root.

## Running the Core Services

`make infra-up` already runs every service in a container on the ports below,
so you do not need these commands to use LedgerMesh. Use them to run one
service from source with auto-reload while you change its code. Stop its
container first, or the port is already taken, then start it in its own
terminal:

```bash
docker compose -f infra/compose.yaml stop coordinator   # or wallet, catalog, audit-ledger, identity
make run-coordinator
```

These targets connect to the Compose databases (host ports 54321 to 54325)
and to the other APIs on `localhost`, so the rest of `make infra-up` must be
running. Set `COORDINATOR_DATABASE_URL`, `WALLET_DATABASE_URL`,
`CATALOG_DATABASE_URL`, `AUDIT_LEDGER_DATABASE_URL` or `IDENTITY_DATABASE_URL`
to use another database. `docker compose -f infra/compose.yaml start coordinator`
brings the container back.

| Service | Command | Port | Health endpoint |
|---|---|---:|---|
| Redemption Coordinator | `make run-coordinator` | 8000 | `http://localhost:8000/health` |
| Wallet | `make run-wallet` | 8001 | `http://localhost:8001/health` |
| Rewards Catalog | `make run-catalog` | 8002 | `http://localhost:8002/health` |
| Audit Ledger | `make run-ledger` | 8003 | `http://localhost:8003/health` |
| Identity (sign-in) | `make run-identity` | 8005 | `http://localhost:8005/health` |

Check a running service from another terminal:

```bash
curl http://localhost:8000/health
```

Expected response:

```json
{"status":"ok","service":"coordinator"}
```

The Wallet Service includes its LM-007 balance, deduction, and refund API. See
[the Wallet service guide](services/wallet/README.md). The Rewards Catalog
includes its LM-008 listing, reservation, release, and fulfillment API. See
[the Catalog service guide](services/catalog/README.md). The Audit Ledger
includes its LM-009 immutable append and transaction timeline API. See
[the Audit Ledger service guide](services/audit_ledger/README.md). The Coordinator
includes its LM-010 idempotent creation, durable status, and transition API. See
[the Coordinator service guide](services/coordinator/README.md). The Identity
Service provides LM-052 sign-in by email with single-use links, server-side
sessions and guest/user/operator roles, without any stored user secret; the
guest demo needs no sign-in. See [authentication](docs/authentication.md) and
[the Identity service guide](services/identity/README.md). Every route is
listed in the [API and event reference](docs/api-and-events.md).

## Core Development Commands

| Command | Purpose |
|---|---|
| `make install` | Install or synchronize root dependencies |
| `make format` | Format the service code and apply safe lint fixes |
| `make lint` | Check formatting and linting |
| `make test` | Run the test suite (`services`, `libs/contracts/tests`, `tests`) |
| `make check` | Run linting and unit tests |
| `make security-scan` | Audit dependencies and scan Git history for secrets ([details](docs/security.md)) |

Run an individual service's health tests with:

```bash
uv run pytest services/coordinator/tests -q
uv run pytest services/wallet/tests -q
uv run pytest services/catalog/tests -q
uv run pytest services/audit_ledger/tests -q
uv run pytest services/identity/tests -q
```

## Messaging Library

The messaging library is isolated under `libs/messaging`. It contains the shared event envelope, Kafka publisher, transactional inbox behavior, and messaging integration tests.

Run its tests separately:

```bash
cd libs/messaging

docker compose -f docker-compose.test.yml up -d --wait
uv sync --python 3.12 --locked
uv run pytest
docker compose -f docker-compose.test.yml down -v
```

Always run the final `docker compose ... down -v` command after testing so the temporary Kafka test environment and volumes are removed.

## Continuous Integration

The main GitHub Actions workflows:

- **`ci.yml`** checks formatting, linting, and core service unit tests.
- **`messaging.yml`** runs messaging-library unit and Kafka integration tests.
- **`contracts.yml`** validates the API and event contracts and their v1 compatibility.
- **`images.yml`** and **`image-build.yml`** build, check, scan and publish the service images ([details](infra/IMAGES.md)).
- **`security.yml`** scans Git history for secrets and audits dependencies ([details](docs/security.md)).
- **`deploy-staging.yml`** deploys every commit on `main` to staging, runs the hosted smoke suite, and restores the last known good release on failure. **`rollback-staging.yml`** rolls back by hand, and **`hosted-smoke.yml`** runs the suite on demand ([staging runbook](docs/deployment/staging.md)).

Before opening or updating a pull request, run the relevant local checks and include the results in the PR description.

## Development Workflow

1. Assign the GitHub issue to yourself and move it to **In Progress**.
2. Create a focused branch from the latest `main`.
3. Implement only the scope of the assigned issue.
4. Add or update tests for behavioral changes.
5. Run the relevant local checks.
6. Push the branch and open a pull request.
7. Link the issue using `Closes #<issue-number>`.
8. Resolve review comments and obtain the required teammate approval before merging.

Branch naming examples:

```text
feat/lm-007-wallet-core
fix/lm-019-inbox-race
docs/lm-001-architecture
test/lm-026-concurrency
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for the complete workflow.

## Correctness Principles

All implementations must preserve the canonical invariants in ADR-001, including:

- Wallet balances never become negative.
- Reward inventory never becomes negative or oversold.
- A logical operation produces at most one business effect.
- A redemption reaches at most one terminal outcome.
- A successful redemption has both its point deduction and inventory allocation.
- An unsuccessful redemption leaves no uncompensated deduction or ghost allocation.
- Late or duplicate events cannot change an existing terminal outcome.

If this README conflicts with ADR-001, ADR-001 is authoritative.

