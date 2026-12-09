# API and event reference (LM-043)

This page lists every HTTP route, Kafka topic and event type, checked against
the code on `main`. The request and response schemas live in the contracts:

- HTTP: `libs/contracts/openapi/<service>.v1.yaml`
- Events: `libs/contracts/schemas/events/` (the envelope and one schema per
  event type), with examples in `libs/contracts/examples/`

Validate them with `make contracts-check` and `make contracts-compat`
([contracts README](../libs/contracts/README.md)).

To see how these calls fit together, read the
[architecture overview](architecture/overview.md).

## Contents

- [Ports](#ports)
- [Route protection](#route-protection)
- [Coordinator](#coordinator)
- [Wallet](#wallet)
- [Catalog](#catalog)
- [Audit Ledger](#audit-ledger)
- [Identity](#identity)
- [Web app](#web-app)
- [Staging public gateway](#staging-public-gateway)
- [Kafka topics](#kafka-topics)
- [Event envelope](#event-envelope)
- [Event types](#event-types)
- [Retry and dead-letter settings](#retry-and-dead-letter-settings)
- [Databases and connection settings](#databases-and-connection-settings)
- [Known contract gaps](#known-contract-gaps)

## Ports

Local Compose (`infra/compose.yaml`). You can change any host port with the
variable shown, for example `WEB_PORT=18080 make infra-up`.

| Component | Host port | Variable |
|---|---:|---|
| Coordinator API | 8000 | `COORDINATOR_PORT` |
| Wallet API | 8001 | `WALLET_PORT` |
| Catalog API | 8002 | `CATALOG_PORT` |
| Audit Ledger API | 8003 | `AUDIT_LEDGER_PORT` |
| Second Coordinator (profile `leadership-demo`) | 8004 | `COORDINATOR_FOLLOWER_PORT` |
| Identity API | 8005 | `IDENTITY_PORT` |
| Web app | 8080 | `WEB_PORT` |
| Kafka (from the host) | 29092 | `KAFKA_PORT` |
| etcd members | 23791, 23792, 23793 | `ETCD_PORT_1..3` |
| PostgreSQL: coordinator, wallet, catalog, audit_ledger, identity | 54321 to 54325 | `<SERVICE>_DB_PORT` |
| Prometheus | 9090 | `PROMETHEUS_PORT` |
| Alertmanager | 9093 | `ALERTMANAGER_PORT` |
| Grafana | 3000 | `GRAFANA_PORT` |
| Jaeger UI | 16686 | `JAEGER_UI_PORT` |
| Mailpit SMTP / web inbox | 1025 / 8025 | `MAILPIT_SMTP_PORT` / `MAILPIT_UI_PORT` |

The host processes serve metrics on these ports:

| Process | Metrics port |
|---|---:|
| Wallet Saga worker | 9101 |
| Catalog Saga worker | 9102 |
| Coordinator Saga worker | 9103 |
| Audit consumer | 9104 |
| Invariant exporter | 9105 |

Change one with `<SERVICE>_METRICS_PORT`.

## Route protection

The Coordinator, Wallet, Catalog and Audit Ledger use the shared safeguards
(LM-042, `libs/messaging/src/ledgermesh_messaging/safeguards.py`;
[security guide](security.md)).

- **Internal and docs routes.** `/internal/*`, `/docs`, `/redoc` and
  `/openapi.json` answer `404`, exactly like an unknown route. They open only
  if `LEDGERMESH_ENV` is `local` or `test`, or if the request carries
  `X-LedgerMesh-Operator-Token` equal to `LEDGERMESH_OPERATOR_TOKEN` (at least
  32 characters).
- **Participant routes have no authentication.** These are the 2PC and the
  direct deduct, refund and reserve routes. They are protected by network
  placement only: the Compose `backend` network, and the staging gateway's
  allowlist. Never publish the service ports directly.
- **Request bodies are capped** at `LEDGERMESH_MAX_REQUEST_BYTES` (1 MiB by
  default).
- **Errors are RFC 9457 problem details** (`type`, `title`, `status`,
  `detail`).

## Coordinator

`services/coordinator/app/main.py`

| Method | Path | Notes |
|---|---|---|
| GET | `/health` | `{"status":"ok","service":"coordinator"}` |
| GET | `/metrics` | Prometheus |
| POST | `/v1/redemptions` | Body `{user_id, reward_id, quantity, coordination_mode}`, where `coordination_mode` is `two_phase_commit` or `saga`. Needs an `Idempotency-Key` header (1 to 128 characters). Returns `202` with `status: REQUESTED`. The same key and body return the same transaction; the same key with a different body returns `409`. Returns `503` with `Retry-After: 2` on a Coordinator that is not the leader. |
| GET | `/v1/redemptions/{transaction_id}` | Current status |
| GET | `/v1/redemptions/{transaction_id}/transitions` | Transition history, used by the web app. Not routed by the staging gateway. |
| GET | `/internal/v1/redemptions/{transaction_id}/transitions` | The same history, internal only |
| POST | `/internal/v1/redemptions/{transaction_id}/execute-2pc` | Run or resume one 2PC redemption now. Internal and leader only. |
| GET | `/internal/v1/2pc/in-doubt` | 2PC rows recovery will act on, with `PRESUME_ABORT`, `RETRANSMIT_COMMIT` or `RETRANSMIT_ABORT` |
| POST | `/internal/v1/2pc/recovery/run` | One recovery pass now. Internal and leader only. |

The Coordinator calls Catalog's `GET /v1/rewards/{id}` for the quote. For
2PC it calls the participants' `/v1/transactions/{id}/prepare|commit|abort`.

## Wallet

`services/wallet/app/main.py`, [service guide](../services/wallet/README.md)

| Method | Path | Notes |
|---|---|---|
| GET | `/health`, `/metrics` | |
| GET | `/v1/wallets/{user_id}` | `{user_id, available_points, version, updated_at}` |
| PUT | `/v1/guest-wallets/{guest_id}` | Web app only. `guest_id` must match `guest-<32 hex>`. Returns `201` when created, `200` if the wallet already exists. |
| POST | `/v1/wallets/{user_id}/deductions` | Direct deduction (LM-007) |
| POST | `/v1/wallets/{user_id}/refunds` | Direct refund (LM-007) |
| POST | `/v1/transactions/{transaction_id}/prepare` | 2PC prepare. Body `{correlation_id, user_id, points, fencing_token}`. Returns `200 {state: PREPARED \| ABORTED}`. |
| POST | `/v1/transactions/{transaction_id}/commit` | 2PC commit. Header `X-Fencing-Token`. Idempotent; returns `409` if the transaction was aborted or the token is stale. |
| POST | `/v1/transactions/{transaction_id}/abort` | 2PC abort. Header `X-Fencing-Token`. Idempotent; writes an `ABORTED` record if no prepare arrived. |
| GET | `/v1/transactions/{transaction_id}` | Participant state: `IN_DOUBT`, `PREPARED`, `COMMITTED` or `ABORTED` |

## Catalog

`services/catalog/app/main.py`, [service guide](../services/catalog/README.md)

| Method | Path | Notes |
|---|---|---|
| GET | `/health`, `/metrics` | |
| GET | `/v1/rewards` | `?available_only=true` by default |
| GET | `/v1/rewards/{reward_id}` | Quote: `{reward_id, point_cost, available_inventory, version}` |
| POST | `/v1/rewards/{reward_id}/reservations` | Direct reservation (LM-008) |
| POST | `/v1/rewards/{reward_id}/releases` | Direct release |
| POST | `/v1/rewards/{reward_id}/fulfillments` | Direct fulfillment |
| POST | `/v1/transactions/{transaction_id}/prepare` | 2PC prepare. Body `{correlation_id, reward_id, quantity, expected_reward_version, expected_point_cost, fencing_token}`. A changed price votes NO; a changed version alone does not (LM-056). |
| POST | `/v1/transactions/{transaction_id}/commit` | 2PC commit (`X-Fencing-Token`) |
| POST | `/v1/transactions/{transaction_id}/abort` | 2PC abort (`X-Fencing-Token`) |
| GET | `/v1/transactions/{transaction_id}` | Participant state |

The Saga flow does not call the direct reservation, release and fulfillment
routes, or Wallet's deductions and refunds. It uses Kafka commands instead.
These routes remain for direct use and tests.

## Audit Ledger

`services/audit_ledger/app/main.py`, [service guide](../services/audit_ledger/README.md)

| Method | Path | Notes |
|---|---|---|
| GET | `/health`, `/metrics` | |
| POST | `/v1/audit-events` | Append one event (idempotent by `event_id`) |
| GET | `/v1/transactions/{transaction_id}/events` | The transaction's timeline |

In normal operation the Audit Ledger's events come from the audit consumer
reading `redemption.events`, not from `POST /v1/audit-events`. The
`audit_events` table rejects `UPDATE`, `DELETE` and `TRUNCATE`.

## Identity

`services/identity/app/main.py`, [authentication](authentication.md)

| Method | Path | Notes |
|---|---|---|
| GET | `/health` | |
| POST | `/v1/auth/login-requests` | Body `{email}`. Always returns `202` with the same message, and emails a single-use link. |
| GET | `/v1/auth/verify` | Confirmation page for the emailed link |
| POST | `/v1/auth/verify` | Exchanges the token for a session cookie |
| POST | `/v1/auth/logout` | Returns `204` |
| GET | `/v1/me` | Needs a signed-in user |
| GET | `/v1/sessions/introspect` | Needs a signed-in user |
| GET | `/v1/operator/auth-events` | Operator role only. Query `limit` (1 to 200) and `before_id`. |

Write routes need `Content-Type: application/json` (otherwise `415`). Every
`/v1/*` response is `Cache-Control: no-store`.

Identity does not use the shared safeguards: its `/docs` stays open and it
has no `/metrics`. It runs in local Compose and staging (behind the web app,
with the Mailpit demo inbox); Kubernetes does not deploy it
([limitations](limitations.md)).

## Web app

`services/web/app/main.py`, [web guide](web.md)

The web app is a backend for the browser pages. It has no database.

- **Upstreams.** It calls the services at `COORDINATOR_URL`, `WALLET_URL` and
  `CATALOG_URL`, with timeout `WEB_UPSTREAM_TIMEOUT_SECONDS` (5).
- **Errors.** An upstream `4xx` is passed through. An upstream `5xx` becomes
  `502`, and a connection error becomes `503`.

| Method | Path | Notes |
|---|---|---|
| GET | `/`, `/demo`, `/console` | Landing page, guest demo, developer console (redeem as a seeded user) |
| GET | `/health` | |
| GET | `/api/rewards` | Catalog rewards, without `smoke-*` fixtures |
| GET | `/api/users/{user_id}/wallet` | Console only. Refuses `guest-*` IDs. |
| POST | `/api/redemptions` | Console only. Creates an `Idempotency-Key` if none is sent. |
| GET | `/api/redemptions/{transaction_id}` | Console only. Status plus history. |
| POST | `/api/guest-sessions` | Starts a guest session: creates a wallet with 1,000 points and sets a signed cookie. Rate limited per IP. |
| GET / DELETE | `/api/guest-sessions/current` | Reads the guest's wallet, or ends the session |
| POST | `/api/demo/redemptions` | A redemption for the cookie's guest. At most 20 per session, rate limited. |
| GET | `/api/demo/redemptions/{transaction_id}` | Only the session's own redemptions |

## Staging public gateway

Caddy in front of staging forwards only an allowlist; everything else returns
`404` (`infra/staging/Caddyfile`). The body limit is 64 KB.

| Public request | Goes to |
|---|---|
| `GET /health` | Coordinator `/health` |
| `GET /health/{coordinator,wallet,catalog,audit-ledger}` | That service's `/health` |
| `POST /v1/redemptions`, `GET /v1/redemptions/{uuid}` | Coordinator |
| `GET /wallet/v1/wallets/{id}` | Wallet (prefix removed) |
| `GET /catalog/v1/rewards[/{id}]` | Catalog (prefix removed) |
| `GET /audit/v1/transactions/{uuid}/events` | Audit Ledger (prefix removed) |
| `GET /`, `GET /demo`, the four `/static/*` files | Web |
| `POST /api/guest-sessions`, `GET`/`DELETE /api/guest-sessions/current`, `GET /api/rewards`, `POST /api/demo/redemptions`, `GET /api/demo/redemptions/{uuid}` | Web |

Not public: `/console`, `/api/users/*`, `/api/redemptions*`, every
`/internal/*`, every participant route, the transition history, the API docs,
and Identity.

## Kafka topics

Topics are declared in `libs/messaging/src/ledgermesh_messaging/topics.py`.
They are created only by `uv run ledgermesh-topics`, because Kafka's
auto-create is off. Run it once per fresh Kafka.

- **Main topics** have 6 partitions, 7-day retention and
  `min.insync.replicas = min(2, replication factor)`.
- **Retry topics.** Each main topic has `<topic>.retry`, with the same key,
  the same partitions and the consumer group `<group>.retry`.
- **Dead-letter topics.** Each main topic also has `<topic>.dlq`, with 1
  partition, 30-day retention and no consumer group.

That makes 15 topics in all.

| Topic | Key | Producer | Consumer group |
|---|---|---|---|
| `wallet.commands` | `user_id` (aggregate) | Coordinator | `wallet-saga` |
| `wallet.results` | `transaction_id` | Wallet | `coordinator-saga` |
| `catalog.commands` | `reward_id` (aggregate) | Coordinator | `catalog-saga` |
| `catalog.results` | `transaction_id` | Catalog | `coordinator-saga` |
| `redemption.events` | `transaction_id` | Coordinator | `audit-ledger` |

Every producer writes through its transactional outbox, which an
`OutboxPublisher` sends to Kafka. Publishing is at least once, and only one
publisher per service is active at a time (advisory lock). Every consumer
records each message in its inbox in the same transaction as its effect, so a
duplicate has no second effect.

## Event envelope

Defined in `libs/contracts/schemas/events/event-envelope.v1.json` and
`libs/messaging/src/ledgermesh_messaging/envelope.py`. `schema_version` is
always `1`.

| Field | Meaning |
|---|---|
| `event_id` | Unique per event; the inbox key |
| `event_type` | e.g. `wallet.deduct_points` |
| `transaction_id`, `correlation_id` | The redemption, and the ID that ties all of its messages together |
| `causation_id` | The `event_id` of the command or event that caused this one |
| `aggregate_type`, `aggregate_id` | `wallet`/`user_id`, `reward`/`reward_id`, or `redemption`/`transaction_id` |
| `aggregate_version` | Set by the owner of the aggregate on its own events. Commands leave it empty. |
| `workflow_step` | Saga step number |
| `fencing_token` | The Coordinator's leader term (0 without leadership) |
| `occurred_at`, `payload` | Event time and event-specific data |

## Event types

| `event_type` | Topic | From → to | Payload |
|---|---|---|---|
| `wallet.deduct_points` | `wallet.commands` | Coordinator → Wallet (step 1) | `user_id`, `points` |
| `wallet.refund_points` | `wallet.commands` | Coordinator → Wallet (compensation) | `user_id`, `points` |
| `catalog.reserve_inventory` | `catalog.commands` | Coordinator → Catalog (step 3) | `reward_id`, `quantity` |
| `catalog.release_inventory` | `catalog.commands` | Coordinator → Catalog (compensation) | `reward_id`, `quantity` |
| `wallet.points_deducted`, `wallet.deduction_rejected`, `wallet.points_refunded`, `wallet.refund_rejected` | `wallet.results` | Wallet → Coordinator | outcome; a rejection has a `reason` |
| `catalog.inventory_reserved`, `catalog.reservation_rejected`, `catalog.inventory_released`, `catalog.release_rejected` | `catalog.results` | Catalog → Coordinator | outcome; a rejection has a `reason` |
| `coordinator.transitioned` | `redemption.events` | Coordinator → Audit (every Saga transition) | `from_status`, `to_status`, `reason`, `coordination_mode` |
| `redemption.committed`, `redemption.aborted` | `redemption.events` | Coordinator → Audit (2PC outcome) | `status`, `coordination_mode`, `user_id`, `reward_id`, `quantity`, `total_points` |

Rejection reasons:

- `insufficient_points`
- `insufficient_inventory`
- `wallet_not_found`
- `reward_not_found`
- `conflict`
- `cancelled`
- `stale_fencing_token`

The full payload schemas are in `libs/contracts/schemas/events/`.

## Retry and dead-letter settings

`libs/messaging/src/ledgermesh_messaging/retry.py`. Every consumer reads these
variables.

| Variable | Default | Meaning |
|---|---|---|
| `LM_RETRY_ATTEMPTS` | 3 | Attempts in process |
| `LM_RETRY_BACKOFF_SECONDS` | 0.2 | First in-process backoff |
| `LM_RETRY_REDELIVERIES` | 5 | Redeliveries through `<topic>.retry` before the DLQ |
| `LM_RETRY_REDELIVERY_DELAY_SECONDS` | 5.0 | Delay before a redelivery |
| `LM_RETRY_MAX_DELAY_SECONDS` | 60 | Cap on any delay |
| `LM_RETRY_HANDLER_TIMEOUT_SECONDS` | 30 | Per-attempt handler timeout |

Read a dead-letter topic with `uv run ledgermesh-dlq <topic>.dlq [--limit N] [--json]`.
Each message carries the reason in `lm-dlq-reason`.

## Databases and connection settings

There is one PostgreSQL 17 per service. In Compose, the user and the database
both have the service's name, the password is `ledgermesh_dev`, and the host
ports are 54321 to 54325. Schemas, constraints and migrations are in the
[database guide](database.md).

Each service reads `<SERVICE>_DATABASE_URL` first, then `DATABASE_URL`, for
example `COORDINATOR_DATABASE_URL`. Alembic migrations read only
`DATABASE_URL`.

| Variable | Used by | Default |
|---|---|---|
| `LEDGERMESH_ENV` | all | unset (closed); `local` in Compose and `make run-*` |
| `LEDGERMESH_OPERATOR_TOKEN` | all | unset |
| `KAFKA_BOOTSTRAP_SERVERS` | workers | `localhost:29092` (Compose: `kafka:19092`) |
| `LM_KAFKA_BOOTSTRAP` | `ledgermesh-topics`, `ledgermesh-dlq`, ops exporter | `localhost:29092` |
| `WALLET_URL`, `CATALOG_URL` | Coordinator, web app | `http://wallet:8001`, `http://catalog:8002` |
| `COORDINATOR_URL` | web app | `http://localhost:8000` |
| `ETCD_ENDPOINTS`, `COORDINATOR_LEADERSHIP_ENABLED` | Coordinator | [leadership](leadership.md) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | all | [tracing](tracing.md) |

## Known contract gaps

- **A route in the spec that the code doesn't have.** `coordinator.v1.yaml`
  still lists `POST /internal/v1/redemptions/{transaction_id}/transitions`
  (`transitionRedemption`). The Coordinator has no such route. State changes
  are deliberately not exposed over HTTP
  ([Coordinator guide](../services/coordinator/README.md#core-api-lm-010)).
  Removing it from the spec is a contract change, so it needs its own PR
  through `make contracts-compat`.
- **No spec for some routes.** `/health`, `/metrics` and the web app's
  routes have no OpenAPI file.
