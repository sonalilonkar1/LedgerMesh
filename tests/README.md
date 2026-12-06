# Cross-service integration and invariant checks (LM-017/LM-031)

Run the cross-service suite against local Compose PostgreSQL:

```bash
make infra-up
make test-2pc-integration
```

The suite creates four temporary databases, migrates each with its service-owned
schema, and always rolls back leaked prepared transactions before dropping them.
It never modifies the normal Coordinator, Wallet, Catalog, or Audit Ledger data.

The 2PC scenarios prove:

- a successful 2PC redemption commits Wallet, Catalog, Coordinator, and Audit;
- a Wallet or Catalog NO vote aborts all prepared effects;
- a prepared Wallet transaction blocks a competing update while the Coordinator
  is unavailable;
- restart recovery releases that lock using presumed abort;
- the post-test invariant checker reports zero violations;
- no PostgreSQL prepared transaction remains after a completed experiment.

The blocking test uses a 700 ms PostgreSQL `statement_timeout`. The JSON report
separates the probe timeout from the useful lock-lifetime measurement:

- `prepared_lock_probe_timeout_seconds` proves a competing update was blocked;
- `prepared_lock_duration_seconds` measures from the completed prepare until
  recovery released the lock and the competing update succeeded.

The LM-031 invariant checker runs automatically after every test in
`tests/integration` and checks the four isolated service databases. It detects
negative wallet balances, invalid inventory, duplicate business effects,
multiple terminal transitions, successful redemptions missing either effect,
and failed/aborted/compensated redemptions with unmatched wallet operations or
active reservations. Tests marked `invariant_checker` intentionally inject bad
state and assert that the checker reports the expected violation.

It also reports any redemptions left non-terminal after a test, grouped by
coordination mode and status. This catches workflows stranded in states such
as `PREPARING` or `COMPENSATING`. Because the automatic check runs in the
autouse fixture's teardown, an invariant violation appears in pytest as a
teardown **ERROR** for that test, not a normal test-body **FAILED** assertion.
The error includes the invariant details, which are also written to the JSON
report.

Measurements, explicit scenario checks, and automatic per-test checks are
recorded in `artifacts/2pc-integration.json`. JUnit results are written to
`artifacts/2pc-integration.xml`; CI retains both for 14 days.

## Competing redemptions (LM-045)

`test_2pc_competing.py` and `test_saga_competing.py` release 8 redemptions at
the same moment (a thread barrier) against real PostgreSQL and check how many
win and that the losers leave no trace:

| Race | Shared resource | Expected in both modes |
|---|---|---|
| Same user, balance for 2, one reward per redemption | Wallet balance | exactly 2 succeed, balance 0 |
| Last unit of one reward | Catalog stock | exactly 1 succeeds, stock 0, losers refunded |
| One reward with enough stock and balance | nothing scarce | all 8 succeed |

The last row used to be a strict `xfail` in 2PC, because the Catalog prepare voted NO when the
Coordinator-quoted reward version was stale. #108 fixed that: the participant now reloads the
reward and retries, so both modes pass it.

The Saga tests keep the real Wallet, Catalog and Coordinator handlers and
databases but replace Kafka with an in-process pump, so each round of messages is
delivered concurrently and the run is self-contained.

Each test runs for seeds 1, 2 and 3 (`pytest -k "same_user and 2"`). A seed fixes
the submission order only; the interleaving after the barrier is decided by the
OS scheduler and PostgreSQL, so failures report every outcome instead of relying
on replay.

To use a different PostgreSQL server:

```bash
LM_TEST_POSTGRES_URL=postgresql+psycopg://user:password@host:5432/database \
  make test-2pc-integration
```

The PostgreSQL role must be allowed to create temporary databases and the
server must have `max_prepared_transactions` greater than zero.

- Unit tests remain next to their owning service.
- Messaging-library tests remain under `libs/messaging/tests`.
- Cross-service integration, failure-injection, and invariant tests live under
  `tests/integration`; LM-017 provides the initial 2PC suite and LM-031 extends
  its shared checker to Saga outcomes.

Database-backed component tests live under `tests/db`. The LM-021 suite in
`tests/db/test_catalog_saga.py` covers transactional Catalog commands, durable
results, early-release tombstones, malformed messages, and restart redelivery.
`tests/db/test_saga_duplicate_delivery.py` (LM-029) races duplicate Wallet and
Catalog deliveries against PostgreSQL and scrapes the workers' real metrics
endpoint to verify duplicate and rejection counter increments.

## Hosted staging checks (LM-048)

`tests/infra/test_staging_*.py` run offline in `make check`. They read
`infra/staging/compose.yaml` and the Caddyfile (replaying the gateway's routes
against allowed and forbidden paths), run `provision.sh` and `bootstrap-wif.sh`
with `--dry-run` and a fake `gcloud`, run `render-env.sh` and `stack.sh` with
fake `gcloud`, `curl` and `docker`, and scan the staging files for committed
credentials. The live checks are `infra/staging/stack.sh verify all` against a
running stack; see `docs/deployment/staging.md`.

The LM-049 deploy tooling is tested the same way. `test_staging_deploy.py` runs
the real `deploy.sh` against a fake Docker host and a fake `stack.sh` that can
fail in any phase: deploy, idempotent redeploy, missing or mismatched images,
automatic rollback, manual rollback, promotion, the lock, image retention and
password redaction. `test_staging_ci.py` covers the workflow helpers in
`infra/staging/ci/` (gate, IAP remote, GitHub deployments) with fake `gh`,
`gcloud` and `sudo`, and `test_staging_workflows.py` checks the deploy and
rollback workflows' triggers, pins, permissions and the hosted smoke contract.

## Hosted smoke suite (LM-050)

`tests/hosted/` checks a deployed environment through its public URL only. It
is skipped entirely unless `LEDGERMESH_HOSTED_BASE_URL` is set, so `make check`
only counts it as skipped; run it with `make hosted-smoke` against an
explicitly chosen environment. See [hosted/README.md](hosted/README.md).
Its own machinery is tested offline in `make check`:
`tests/infra/test_hosted_smoke_support.py` (configuration, bounded backoff,
unique keys, diagnostics) and `tests/infra/test_staging_fixtures.py` (the
per-run fixture script against SQLite copies of the wallet and reward tables,
and `stack.sh fixtures` with a fake `docker`).
