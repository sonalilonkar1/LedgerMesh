# Hosted staging runbook (LM-048, LM-049, LM-050)

Staging is a single Google Compute Engine VM that runs the LedgerMesh images with Docker Compose behind Caddy. The decision, alternatives and cost estimate are in [ADR-002](../architecture/ADR-002-hosted-staging.md). ADR-001 wins on any conflict.

| | |
|---|---|
| **URL** | **https://34-83-5-88.sslip.io** (static IP `34.83.5.88`; `provision.sh status` prints it). The same value is in the README and in the GitHub `staging` environment's `STAGING_URL` variable. |
| Project, region, zone | `ledgermesh-staging`, `us-west1`, `us-west1-b` |
| VM | `ledgermesh-staging`, `e2-standard-4`, Debian 12, `linux/amd64` |
| Data | Disk `ledgermesh-data`, mounted at `/var/lib/ledgermesh`, snapshot daily, 7-day retention |
| Budget | **Not created yet.** The person who provisioned it has no access to the project's billing account, so step 10 of `provision.sh up` failed. A billing-account admin should create the 50 USD budget (§3, step 10) in the console. |
| Files | `infra/staging/` (Compose file, Caddyfile and scripts) |

Every commit on `main` whose images are published is deployed automatically (LM-049, [§4](#4-deploy-and-roll-back)), smoke-tested through the public URL by the hosted smoke suite (LM-050), and rolled back automatically if anything fails. This runbook covers provisioning, deployment, rollback and operating the environment by hand.

## Contents

1. [Architecture](#1-architecture)
2. [Public API](#2-public-api)
3. [Provision](#3-provision)
4. [Deploy and roll back](#4-deploy-and-roll-back)
5. [Verify](#5-verify)
6. [Stop, start and cost](#6-stop-start-and-cost)
7. [Inspect logs and failures](#7-inspect-logs-and-failures)
8. [Backup and reset](#8-backup-and-reset)
9. [Disaster recovery](#9-disaster-recovery)
10. [Secrets and rotation](#10-secrets-and-rotation)
11. [Admin access](#11-admin-access)
12. [GitHub `staging` environment](#12-github-staging-environment)
13. [Teardown](#13-teardown)
14. [Local validation](#14-local-validation)
15. [Landing page and guest demo](#15-landing-page-and-guest-demo)
16. [Known limitations](#16-known-limitations)
17. [Monitoring and alerting](#17-monitoring-and-alerting)
18. [Grafana and Jaeger](#18-grafana-and-jaeger)

## 1. Architecture

```text
Internet ──TCP 80/443──▶ caddy ──proxy──▶ coordinator + coordinator-b :8000 (leader only), wallet :8001,
        (edge: egress, Caddy only)   (internal)  catalog :8002, audit-ledger :8003, web :8080, lab :8090
                                                     │
                                         backend (internal: no egress, no ports)
                                                     │
              kafka :19092 ◀── wallet-saga, catalog-saga, audit-consumer (the Coordinator's Saga worker runs inside the leader)
              etcd :2379 (Coordinator leader election, LM-058)
              coordinator-db, wallet-db, catalog-db, audit-ledger-db (PostgreSQL 17, :5432)
```

- **Two Coordinators (LM-058):** `coordinator` and `coordinator-b` run the same image and settings. They elect a leader through `etcd` ([docs/leadership.md](../leadership.md)). Only the leader runs the recovery loop and the Saga worker, and only the leader answers `GET /leadership` with 200, so Caddy sends Coordinator traffic to whichever one is leader (`lb_policy first`, health check on `/leadership`). If the leader stops, the other takes over within about 10 seconds. `etcd` is a single node: it gives real failover between the two Coordinators, not high availability of the VM.

- **Firewall:** only TCP 80 and 443 are open to the internet. TCP 22 is open only to Google's IAP range `35.235.240.0/20`. The VM uses its own VPC, `ledgermesh-staging`, not the `default` network.
- **Containers** (`infra/staging/compose.yaml`): Kafka, five PostgreSQL databases, four APIs, four Kafka consumers, the web app (landing page and guest demo, §15), the Identity Service with its Mailpit demo inbox (sign-in, §15), monitoring (§17), Jaeger and Grafana (§18) and Caddy. Only Caddy has host ports. Every container has `restart: unless-stopped`, CPU and memory limits, and `json-file` logs capped at 5 × 10 MB.
- **Images:** `ghcr.io/sonalilonkar1/ledgermesh-<service>:<full commit sha>` ([IMAGES.md](../../infra/IMAGES.md)). The four consumers run the same images with a different command (`python -m services.<service>.app.saga_worker`, `python -m services.audit_ledger.app.event_worker`).
- **Data** on the persistent disk:

  | Path under `/var/lib/ledgermesh` | Contents |
  |---|---|
  | `kafka/` | Kafka log directory (owned by UID 1000, the `apache/kafka` user) |
  | `etcd/` | etcd data. Keep it: its revision is the Coordinator's fencing token, and a fresh etcd starts the count again, so a Participant could reject the new leader's tokens as stale |
  | `postgres/<service>/` | One PostgreSQL data directory per service |
  | `caddy/data`, `caddy/config` | Certificates and the ACME account, kept so restarts do not request new certificates |
  | `releases/` | Release records, bundles, `current`, `last-known-good` and `history.jsonl` (LM-049, [§4.2](#42-release-records-and-last-known-good)) |
  | `deploy-logs/` | One log per deploy, promote and rollback, and the failing release's redacted log bundle |

- **Settings:** `LEDGERMESH_ENV=staging`, so the Coordinator's `/internal/*` routes return 404 at the application too. `RUN_MIGRATIONS=false`; migrations run as a separate step. Kafka has `auto.create.topics.enable=false`. Every database runs with `max_prepared_transactions=100`.

## 2. Public API

Caddy (`infra/staging/Caddyfile`) forwards only these routes. Everything else, including `/internal/*`, FastAPI `/docs` and `/openapi.json`, the web app's seeded-user console (`/console`, `/api/users/*`, `/api/redemptions*`), Wallet's guest-wallet creation (`/v1/guest-wallets/*`), and every participant write route (`deductions`, `refunds`, `prepare`, `commit`, `abort`, `reservations`, `releases`, `fulfillments`, `audit-events`), returns **404**.

| Method and path | Forwarded to |
|---|---|
| `GET /health` | Coordinator `/health` |
| `POST /v1/redemptions` | Coordinator |
| `GET /v1/redemptions/{transaction_id}` | Coordinator |
| `GET /health/coordinator`, `/health/wallet`, `/health/catalog`, `/health/audit-ledger` | That service's `/health` |
| `GET /wallet/v1/wallets/{user_id}` | Wallet `/v1/wallets/{user_id}` |
| `GET /catalog/v1/rewards`, `GET /catalog/v1/rewards/{reward_id}` | Catalog `/v1/rewards…` |
| `GET /audit/v1/transactions/{transaction_id}/events` | Audit Ledger `/v1/transactions/{transaction_id}/events` |
| `GET /`, `GET /demo`, `GET /static/{demo.js,ui.js,polling.js,styles.css}` | Web app: landing page and guest demo (§15) |
| `POST /api/guest-sessions`, `GET` and `DELETE /api/guest-sessions/current` | Web app: start, read and end a guest session |
| `GET /api/rewards`, `POST /api/demo/redemptions`, `GET /api/demo/redemptions/{transaction_id}` | Web app: the guest's rewards, redemptions and their status |
| `GET /lab`, `GET /static/{lab.js,lab-view.js}` | Web app: failure scenario lab page (§15.1) |
| `GET /api/lab`, `POST` and `DELETE /api/lab/access`, `POST` and `GET /api/lab/runs`, `GET /api/lab/runs/{run_id}` | Web app: lab scenarios and access state, the access code, and runs |
| `GET /signin`, `GET /auth/verify`, `GET /static/signin.js` | Web app: sign-in page, where the emailed link lands (LM-052) |
| `POST /api/auth/login-requests`, `POST /api/auth/verify`, `POST /api/auth/logout`, `GET /api/me` | Web app, which forwards to the private Identity Service |
| `/inbox`, `/inbox/*` (viewer login, else 401) | Mailpit sign-in demo inbox (LM-052, [runbook](../runbooks/signin-demo.md)) |
| `/grafana`, `/grafana/*` (viewer login, else 401) | Grafana, read-only as a Viewer (§18) |
| `/jaeger`, `/jaeger/*` (viewer login, else 401) | Jaeger UI and query API (§18) |

`transaction_id` must be a hyphenated UUID; `user_id` and `reward_id` are up to 128 characters of `A-Z a-z 0-9 . _ -` and may not start with a dot. HTTP redirects to HTTPS. Requests over 64 KB are rejected.

2PC cannot be started through this API: `POST /v1/redemptions` only records the request, and 2PC runs through the Coordinator's internal `execute-2pc` route, which is not public and is disabled outside `local` and `test`.

## 3. Provision

`infra/staging/provision.sh` creates everything with `gcloud`. It is idempotent: each resource is looked up and created only if missing, so re-running it is safe and also refreshes the VM's startup script and metadata. Only a `NOT_FOUND` / "was not found" answer counts as missing: any other lookup error (permission denied, API disabled, network) stops the script, so a re-run never adds a second password version or a duplicate budget because a list call failed.

**Who runs it:** a project Owner (or someone with Compute Admin, Security Admin, Secret Manager Admin, Service Account Admin and Billing Account Costs Manager on the billing account). Billing must be enabled on the project.

```bash
gcloud auth login
gcloud config set project ledgermesh-staging

# 1. See every command first. Nothing runs.
make staging-provision-dry-run
bash infra/staging/provision.sh up --dry-run \
  --billing-account <BILLING_ACCOUNT_ID> --acme-email <contact email> \
  --admin-member user:<teammate email> --admin-member user:<teammate email>

# 2. Create it.
bash infra/staging/provision.sh up \
  --billing-account <BILLING_ACCOUNT_ID> --acme-email <contact email> \
  --admin-member user:<teammate email> --admin-member user:<teammate email>
```

`up` does, in order:

1. Enables the Compute, IAP, Secret Manager, Billing Budgets, Resource Manager, OS Login and IAM APIs.
2. Creates the VPC `ledgermesh-staging` and subnet `ledgermesh-staging-us-west1` (`10.20.0.0/24`).
3. Creates two firewall rules for the network tag `ledgermesh-staging`: `allow-web` (TCP 80 and 443 from anywhere) and `allow-iap-ssh` (TCP 22 from `35.235.240.0/20`).
4. Reserves the static IPv4 `ledgermesh-staging-ip`.
5. Creates the VM service account `ledgermesh-staging-vm`, with only `roles/logging.logWriter` at project level.
6. Creates the five secrets `ledgermesh-staging-{coordinator,wallet,catalog,audit-ledger,identity}-db-password`. If a secret has no enabled version, it adds a random 64-hex-character value (`openssl rand -hex 32`), piped straight to Secret Manager and never printed. The VM service account gets `secretAccessor` on each of these five secrets only.
7. Creates the daily snapshot schedule `ledgermesh-data-daily` (7 days, snapshots kept if the disk is deleted) and the 30 GB `pd-balanced` disk `ledgermesh-data`.
8. Creates the VM: Shielded VM, the VM service account, the data disk attached with `auto-delete=no`, OS Login on, project SSH keys blocked, `vm-startup.sh` as the startup script, `deploy-agent.sh` as the metadata `ledgermesh-deploy-agent`, and the metadata `ledgermesh-site-address=<ip-with-dashes>.sslip.io` and `ledgermesh-acme-email`.
9. Grants each `--admin-member` IAP tunnelling (only to port 22), `compute.viewer`, OS Login admin on the VM, and `serviceAccountUser` on the VM service account (OS Login requires it for a VM that runs as a service account).
10. Creates the billing budget `ledgermesh-staging` (default 50 USD a month; `--budget-amount` changes it) with alerts at 50%, 90% and 100%, filtered to this project. Budget alerts are emailed to the billing account's admins. A budget does **not** stop spending.

It prints the staging URL at the end.

**Startup script.** On every boot, `vm-startup.sh` installs Docker Engine and the Compose plugin from Docker's apt repository if they are missing, formats the data disk only if it has no filesystem, mounts it at `/var/lib/ledgermesh` (fstab by UUID), makes `docker.service` require that mount (so containers never start on an empty boot-disk directory), creates the data directories, enables Docker log rotation, rejects metadata-server traffic from containers and from every non-root process, and installs the deploy agent with its sudoers rule ([§12](#12-github-staging-environment)). Follow it with:

```bash
gcloud compute ssh ledgermesh-staging --zone us-west1-b --tunnel-through-iap \
  --command 'sudo journalctl -u google-startup-scripts.service --no-pager | tail -50'
```

It ends with `ledgermesh-startup: ready: docker …`.

**For LM-049**, run once afterwards: `bash infra/staging/bootstrap-wif.sh` (use `--dry-run` first), then re-run the startup script as it prints (or reboot) so the deploy agent's sudoers rule is written. See [§12](#12-github-staging-environment).

## 4. Deploy and roll back

### 4.1 Automatic deploy from `main`

`.github/workflows/deploy-staging.yml` runs when the **Service images** workflow (`.github/workflows/images.yml`) completes for `main`, and by hand (**Actions → Deploy staging → Run workflow**, from `main`, with a full commit SHA on `main`). Only one staging change runs at a time (concurrency group `staging-deploy`, never cancelled mid-way; the manual rollback workflow uses the same group). On the VM, every `deploy.sh` command that changes state takes a lock in `/var/lib/ledgermesh/releases/.lock`. A second invocation waits for it with backoff, for up to `--lock-timeout` seconds (default 300), and then fails. Short operations such as `promote`, or a manually started smoke run's fixture setup, therefore queue instead of failing a deployment. A lock whose process is gone is removed.

| Job | What it does |
|---|---|
| **Gate** | `infra/staging/ci/gate.sh`. For a `workflow_run`: the Service images run must have succeeded, been triggered by `core-ci` (`event == workflow_run`) for `main` in this repository, and all four `publish / publish ledgermesh-<image>` jobs must have succeeded. If `core-ci` failed, the publish jobs were skipped but the run still "succeeded": the gate ends green with `deploy=false` and a notice. The commit deployed is the one named in the run's title, `Service images <sha>` (`run-name` in `images.yml`), which is the commit `core-ci` tested and the run built. The run's `head_sha` is not used: for a `workflow_run`-triggered run it is `main`'s tip when the run was queued, so after quick merges it names a newer commit whose images may not exist yet. The commit must also still be `main`'s tip: image runs for consecutive commits run in parallel and can finish in any order, and an older commit's run ends with `deploy=false` and a notice instead of replacing a newer release (the tip's own run deploys it). For a manual run: the run must be on `main`; any published commit on `main` may be deployed, older ones included (recovery). In both cases the commit must be an ancestor of `origin/main` and contain `infra/staging/deploy.sh`, and the four GHCR digests are looked up with `infra/scripts/ghcr_digest.sh`. |
| **Deploy** | Records a GitHub deployment for the exact SHA (`in_progress`), authenticates to Google Cloud with Workload Identity Federation (no stored key), runs `check-deploy-access.sh` (the deploy identity must be refused every secret, a VM service-account token, `sudo` and the metadata token, §12), then `infra/staging/ci/remote.sh deploy <sha> --no-promote`: over IAP SSH with OS Login it runs `sudo -n /usr/local/sbin/ledgermesh-deploy deploy …`, and the deploy agent checks that `<sha>` is on `main`, downloads `infra/staging` at `<sha>` from GitHub and runs that commit's `deploy.sh`. Nothing is uploaded. Then `remote.sh status --expect <sha>`. |
| **Hosted smoke** | Calls `.github/workflows/hosted-smoke.yml` (LM-050) with `base_url` = `STAGING_URL` and `expected_revision` = the SHA. |
| **Promote** | `deploy.sh promote <sha>`: the release becomes last-known-good. Marks the GitHub deployment `success` with the staging URL. |
| **Restore last known good** | Runs if any job after the gate failed or was cancelled: collects a redacted log bundle (`deploy.sh logs`) as the artifact `staging-deploy-logs-<sha>-<attempt>` (kept 14 days), runs `deploy.sh rollback last-known-good --after-failed <sha>`, shows `status`, and marks the GitHub deployment `failure`. The run stays red. If the failed SHA is itself last-known-good (an idempotent redeploy of the live release that then failed smoke), nothing older is restored: `deploy.sh` logs that and records `smoke_failed_on_last_known_good` in `history.jsonl`, and the deployment's description says the release is still live. Restore an older SHA with the manual rollback if needed. |

`deploy.sh deploy` on the VM, step by step:

1. **Images.** Pulls `ghcr.io/sonalilonkar1/ledgermesh-{coordinator,wallet,catalog,audit-ledger}:<sha>`, reads each registry digest, and checks it equals the digest the gate looked up and that the image's `LEDGERMESH_REVISION` is `<sha>`. If any image is missing or wrong it exits **10** before anything changes: the running release keeps running.
2. **Record.** Copies the downloaded bundle to `releases/<sha>/bundle/`, writes `releases/<sha>/images.env` with the digest-pinned references (`…@sha256:…`), and starts `releases/<sha>/release.json` (`status: deploying`, previous release, actor, run URL, start time).
3. **Bring-up**, with that bundle's `stack.sh up` and the pinned images: render `/etc/ledgermesh/staging.env` from Secret Manager; start Kafka and the databases (`compose up --wait`, bounded by `--wait-timeout`, default 300 s); check `max_prepared_transactions`; run `alembic upgrade head` for each service; run the LM-018 topic bootstrap (`ledgermesh-topics`) before any consumer starts and check the 15 topics; start the APIs and Caddy (`--wait`, bounded); start the four workers; run every check (`verify all`: health through Caddy over HTTPS, ports, prepared transactions, topics, database isolation, workers stable for 20 s).
4. **Revision.** Every API and worker container must run exactly the recorded image reference with `LEDGERMESH_REVISION=<sha>`.
5. **Done.** `status: healthy`, `current` points at `<sha>`, `/opt/ledgermesh/staging` links to its bundle. The workflow promotes it after the smoke suite; by hand, `deploy` promotes it immediately unless `--no-promote` is given.

If anything in steps 2 to 4 fails, `deploy.sh` saves the failing containers' logs (`deploy-logs/<sha>-<time>-failed.tgz`, passwords redacted), restores the last-known-good release from **its own** bundle and image digests, re-pulling by digest if needed, with **no rebuild, no migrations and no topic bootstrap**, and exits **20**. It exits **21** if the restore failed too, and **22** on the very first deploy, when there is nothing to restore.

**Idempotent.** Deploying the SHA that is already running again is safe: images are already present, migrations and the topic bootstrap are no-ops, Compose leaves unchanged containers alone, and the record's `attempts` goes up by one.

**Why promote after the smoke suite.** If the release were last-known-good as soon as it was healthy, a smoke failure could only "restore" the release that just failed. Promoting after the smoke suite means a smoke failure restores the previous good release.

**Migrations must stay backward compatible** with the previous release (add first, remove in a later release): a rollback runs the previous image against the newer schema, and never migrates down.

**Skipped commits.** GitHub keeps only the newest pending run per concurrency group, so after several quick merges an intermediate commit may never be deployed; the newest one is. Image runs can also finish out of order; the gate then skips the older commit (see **Gate** above), so staging never moves back to an older commit by itself.

**Pull requests can never deploy:** the workflow has no `pull_request` trigger; the gate checks the triggering run's event and repository (a fork's pull request can have a branch called `main`); the Workload Identity provider only accepts tokens for `refs/heads/main` of `sonalilonkar1/LedgerMesh` (§12); and the `staging` environment allows only `main`. A `workflow_run` workflow only runs once its file is on the default branch, so nothing deploys before this workflow is merged.

### 4.2 Release records and last known good

On the VM, under `/var/lib/ledgermesh/releases/` (on the persistent disk, so they survive VM recreation):

| Path | Contents |
|---|---|
| `<sha>/release.json` | `sha`, `status`, `actor`, `run_url`, `url`, `started_at`, `healthy_at`, `finished_at`, `promoted_at` (UTC), `attempts`, `images` and `digests` per service, `previous_last_known_good`, `failed_phase`, `rolled_back_to` |
| `<sha>/images.env` | The four digest-pinned image references (no secrets) |
| `<sha>/bundle/` | `infra/staging` as deployed: Compose file, Caddyfile, scripts |
| `current` | The SHA that should be running |
| `last-known-good` | The SHA a failure restores |
| `history.jsonl` | One line per event: `deploy_started`, `healthy`, `promoted`, `deploy_failed`, `rollback_started`, `rolled_back`, `rollback_failed` |

`status` values: `deploying`, `healthy` (up and verified, not yet promoted), `promoted` (last-known-good), `failed`, `failed_rolled_back`, `smoke_failed_rolled_back`, `rollback_failed`, `failed_no_rollback`.

```bash
gcloud compute ssh ledgermesh-staging --zone us-west1-b --tunnel-through-iap
sudo bash /opt/ledgermesh/staging/deploy.sh status          # current, last known good, every container's image and revision
sudo cat /var/lib/ledgermesh/releases/<sha>/release.json
sudo tail -n 20 /var/lib/ledgermesh/releases/history.jsonl
```

From a laptop with the same access (§11): `bash infra/staging/ci/remote.sh status`.

`deploy.sh` keeps the images of the newest three releases plus the current and last-known-good ones and removes older ones (`--keep`); a rollback to an older release pulls its images again by digest.

### 4.3 When a deploy fails

1. Open the failed **Deploy staging** run. The **Restore last known good** job shows whether the restore worked and what is running now (`remote.sh status`).
2. Download the artifact `staging-deploy-logs-<sha>-<attempt>`. It holds:
   - `summary.txt`: current and last-known-good SHAs;
   - `releases/<sha>.json` (look at `failed_phase`) and `releases/history.jsonl`;
   - `deploy-logs/<sha>-<time>.log`: the deploy's own output, including `stack.sh`'s phases and the failing command's output;
   - `deploy-logs/<sha>-<time>-failed/`: every container's logs, `ps.txt` and `containers.txt` as they were **before** the rollback;
   - `now/`: the containers' logs after the rollback.

   Every database password is replaced by `[REDACTED]`, and the bundle is not written if one would remain.
3. Read the phase:

   | `failed_phase` | Where to look |
   |---|---|
   | (exit 10, no record) | The **Deploy on the VM** step: an image is missing or its digest or revision does not match. Nothing changed. |
   | `env` | Secret Manager access of the VM service account; instance metadata `ledgermesh-site-address`. Nothing was changed; the automatic rollback reuses the existing `/etc/ledgermesh/staging.env` (mode `0600`, all keys set) instead of reading Secret Manager again, so it does not fail at the same step. |
   | `images` | Pulling a recorded digest (registry reachable?) |
   | `data-tier`, `prepared-transactions` | `kafka.log`, `<service>-db.log`; is the data disk mounted? |
   | `migrations` | The `alembic` output in the deploy log. The schema stays at the last successful revision, and the restored release must work with it. |
   | `topics` | The `ledgermesh-topics` output in the deploy log; `kafka.log` |
   | `services` | The service's log and `containers.txt` (health status); `compose up --wait` timed out or a container became unhealthy |
   | `workers`, `verify` | The `verify` output in the deploy log: which check failed; the worker's log if it restarted |
   | `revision` | A container is not running the recorded image (see the `FAIL` lines) |
   | smoke failed (`smoke_failed_rolled_back`) | The **Hosted smoke** job's test output |

4. If the restore failed too (`rollback_failed`, exit 21), staging may be down: follow §7 on the VM and roll back by hand (§4.4) to an older release.

### 4.4 Roll back

**Workflow:** **Actions → Roll back staging → Run workflow** on `main`, `target`:

- `previous`: the newest release that was last-known-good, other than the one running now;
- `last-known-good`;
- a full commit SHA that staging ran and promoted before (`deploy.sh status`, `history.jsonl`).

It resolves the target on the VM, restores it from its own bundle and image digests (no rebuild, no migrations, no topic bootstrap), checks every container's revision, runs the hosted smoke suite, and records a GitHub deployment for that SHA. The restored release becomes last-known-good. If the smoke suite fails, the run is red and nothing else is rolled back: pick another target.

**By hand** (an admin, §11):

```bash
bash infra/staging/ci/remote.sh rollback previous          # or last-known-good, or <sha>
bash infra/staging/ci/remote.sh status --expect <sha>
```

A release that never became last-known-good (for example one that failed) cannot be a target.

### 4.5 Deploy by hand

From any checkout, as an admin (§11; admins' sudo covers the agent too). The commit must be on `main` and its images must be published.

```bash
bash infra/staging/ci/remote.sh deploy <sha> --actor <your GitHub login>   # promotes when healthy
bash infra/staging/ci/remote.sh status --expect <sha>
```

Add `--no-promote` to promote later with `remote.sh promote <sha>`. `GCP_PROJECT_ID`, `GCP_ZONE` and `STAGING_VM_NAME` (or `--project`, `--zone`, `--vm`) select the VM; the defaults are `ledgermesh-staging`, `us-west1-b` and `ledgermesh-staging`.

`stack.sh` can still be run directly on the VM (`sudo bash /opt/ledgermesh/staging/stack.sh …`, §5 and §7), but `stack.sh up` does not write release records, so the next failed deploy would not know about it. Prefer `deploy.sh`.

## 5. Verify

On the VM:

```bash
S="sudo bash /opt/ledgermesh/staging/stack.sh"
$S verify all            # everything below
$S verify health         # Docker health of every container, then HTTPS /health and /health/<service> through Caddy
$S verify ports          # only caddy publishes host ports, and only 80/tcp and 443/tcp
$S verify topics         # the 15 LM-018 topics with the right partition counts, no others; auto-create off
$S verify prepared-transactions  # max_prepared_transactions > 0; count and age of pg_prepared_xacts
$S verify egress         # only caddy is on a network with internet egress; no container reaches the GCE metadata server
$S verify db-isolation   # each service's credentials connect to its own database and are rejected by the other three
$S verify workers        # the four consumers stay running with no restarts for 20 s
```

From your laptop:

```bash
URL=https://34-83-5-88.sslip.io
curl -fsS "$URL/health"
for s in coordinator wallet catalog audit-ledger; do curl -fsS "$URL/health/$s"; echo; done
curl -s -o /dev/null -w '%{http_code}\n' "$URL/internal/v1/2pc/in-doubt"   # 404
curl -s -o /dev/null -w '%{http_code}\n' -X POST "$URL/wallet/v1/wallets/x/deductions"  # 404

# Nothing but 80 and 443 answers from the internet (22 is IAP-only).
IP=34.83.5.88
for p in 22 5432 8000 8001 8002 8003 9092 19092 29092 2019; do
  nc -z -w 3 "$IP" "$p" && echo "OPEN $p (unexpected)" || echo "closed $p"
done
```

### 5.1 Hosted smoke suite (LM-050)

The suite in `tests/hosted/` checks a deployed environment end to end through the public URL only: health and service identity, the gateway allowlist (40 forbidden requests must get Caddy's empty 404), closed ports, and Saga redemptions to `COMPLETED`, `FAILED` (insufficient points) and `COMPENSATED` (exhausted inventory) with exactly-once wallet and catalog effects, idempotency-key replay and conflict, the audit trail and the correlation id. 2PC cannot be started through the public API and is skipped with the reason. Details, the full case list and every setting: [tests/hosted/README.md](../../tests/hosted/README.md).

It runs automatically after every deploy and rollback (`.github/workflows/hosted-smoke.yml`). To run it by hand, choose the environment explicitly:

- **GitHub:** Actions, **Hosted smoke**, *Run workflow*, `base_url` = `STAGING_URL`.
- **Laptop:** `bash infra/staging/ci/remote.sh fixtures <run_id>`, then `LEDGERMESH_HOSTED_BASE_URL=<STAGING_URL> LEDGERMESH_HOSTED_RUN_ID=<run_id> LEDGERMESH_HOSTED_REQUIRE_FIXTURES=true make hosted-smoke`.

Each run first creates its own fixtures on the VM (`deploy.sh fixtures <run_id>`, run by the smoke workflow over IAP SSH). It uses the running release's `fixtures.py`, piped into the running `wallet` and `catalog` containers, so each service's rows are written with that service's own credentials and nothing leaves the containers. Only `smoke-<run_id>-*` rows are inserted, with a plain `INSERT` (a reused run id fails), and the script refuses unless `LEDGERMESH_ENV` is `staging`, `local` or `test`. When `expected_revision` is given, the workflow also runs `remote.sh status --expect <sha>` first. It also checks out that commit, so the tests in `tests/hosted/` come from the deployed release and match its `fixtures.py` even when `main` has moved on. Without `expected_revision` (a manual run), the tests come from the workflow's own commit. The fixture step takes the VM's deploy lock, which waits (bounded) for a running deploy, promote or rollback, so a manual run cannot make one of them fail.

When it fails, open the run's `hosted-smoke-<run_id>` artifact: `junit.xml` and `diagnostics.json` (per scenario: transaction and correlation ids, the statuses seen while polling, audit events, final balances; only public API data). Then look the transaction up on the VM (§7), for example `stack.sh logs coordinator coordinator-b | grep <transaction_id>` (the Saga worker runs in whichever Coordinator is leader).

## 6. Stop, start and cost

```bash
bash infra/staging/provision.sh stop    # VM stopped; disks, snapshots and the IP are still billed
bash infra/staging/provision.sh start
bash infra/staging/provision.sh status  # state, IP, URL
```

After a start, the startup script remounts the data disk, Docker starts, and every container comes back because of `restart: unless-stopped`. Check with `stack.sh verify all`.

Estimated cost (ADR-002 §3, estimates to confirm in the pricing calculator): about **$108 a month** running continuously, about **$13 to $15 a month** while stopped. Stop the VM whenever it is not needed for a demo or a test run.

## 7. Inspect logs and failures

Everything below runs on the VM (`gcloud compute ssh ledgermesh-staging --zone us-west1-b --tunnel-through-iap`).

```bash
S="sudo bash /opt/ledgermesh/staging/stack.sh"
DC="sudo docker compose -p ledgermesh-staging -f /opt/ledgermesh/staging/compose.yaml --env-file /etc/ledgermesh/staging.env"

$S ps                                 # state, health and restarts of every container
$S logs --tail 200 coordinator        # one service (also: wallet-saga, kafka, caddy, ...)
$S logs --follow coordinator coordinator-b   # the leader also runs the Saga worker
$S collect-logs /tmp/ledgermesh-logs.tgz   # every service's logs with passwords redacted (checked)
```

To download the bundle: `gcloud compute scp --tunnel-through-iap --zone us-west1-b ledgermesh-staging:/tmp/ledgermesh-logs.tgz .`

Service logs are structured JSON (LM-032, [docs/logging.md](../logging.md)); filter one redemption with `grep <transaction_id>`. Each service logs `starting <service> revision=<sha>` at startup, and `docker inspect --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}' <container>` shows the running revision.

**Kafka**

```bash
$DC exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 --describe
$DC exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:19092 --describe --all-groups   # lag per consumer group
$DC exec coordinator python -m ledgermesh_messaging.dlq wallet.commands.dlq \
  --bootstrap-servers kafka:19092 --limit 20                                     # dead letters (LM-024)
```

**PostgreSQL** (connects over the container's local socket; no password is typed)

```bash
$DC exec wallet-db psql -U wallet -d wallet
$DC exec coordinator-db psql -U coordinator -d coordinator -c \
  "SELECT gid, prepared, owner, database FROM pg_prepared_xacts ORDER BY prepared"
```

Before resolving a prepared transaction by hand, follow `infra/README.md` ("Prepared-transaction operations"): never bulk-clean in staging.

**Common failures**

| Symptom | Look at |
|---|---|
| `stack.sh up` stops at "starting the data tier" | `$S logs kafka` (a changed `CLUSTER_ID` makes Kafka refuse its existing data); `$S logs wallet-db`; is `/var/lib/ledgermesh` mounted (`mountpoint /var/lib/ledgermesh`)? |
| A migration fails | The output of that `alembic` run; the schema is left at the last successful revision |
| `verify health` waits on HTTPS | `$S logs caddy`: certificate issuance needs ports 80 and 443 reachable from the internet and the sslip.io name resolving to the VM's IP. If Let's Encrypt fails, Caddy retries and can fall back to its other default issuer. |
| A worker keeps restarting | `$S logs <worker>`: usually the database or Kafka was unavailable |
| Redemptions stay `REQUESTED` | The leader's logs (`coordinator` or `coordinator-b`), consumer-group lag, and whether there is a leader at all: `$S logs etcd` |
| Every Coordinator route returns 502 or 503 | No Coordinator is leader. `$S logs etcd`, then `$S logs coordinator coordinator-b` for `leadership` lines |

## 8. Backup and reset

**Snapshots.** The data disk is snapshotted daily (7 days kept). On demand:

```bash
gcloud compute snapshots create ledgermesh-data-manual-$(date -u +%Y%m%d%H%M) \
  --source-disk ledgermesh-data --source-disk-zone us-west1-b
```

For a consistent snapshot, stop the stack first (`$S down`), or accept a crash-consistent copy (PostgreSQL and Kafka recover from one).

**Logical backup** of one database, on the VM:

```bash
$DC exec -T wallet-db pg_dump -U wallet -d wallet --format custom > /tmp/wallet.dump
```

**Reset staging data** (destructive: deletes every redemption, balance, reward and Kafka message):

```bash
$S down
sudo sh -c 'rm -rf /var/lib/ledgermesh/kafka/* /var/lib/ledgermesh/postgres/*/*'
sudo bash /opt/ledgermesh/staging/stack.sh --sha <sha> up    # recreates schemas and topics
```

Keep `caddy/` so the certificate is not requested again. `infra/scripts/seed.py` refuses to run outside `local` and `test`, so staging is not seeded with the local baseline data.

## 9. Disaster recovery

| Failure | Recovery |
|---|---|
| Container crash | Docker restarts it (`unless-stopped`). |
| VM reboot or stop/start | The startup script remounts the disk; Docker starts after the mount and restarts every container. Verify with `stack.sh verify all`. |
| VM deleted or broken | The data disk survives (`auto-delete=no`), and with it the release records. Re-run `provision.sh up` (it recreates the VM and attaches the existing disk; the startup script finds the filesystem and does not format it), then `remote.sh rollback last-known-good` (§4.4), which pulls the recorded images by digest. |
| Data disk lost or corrupted | Create a disk from the newest snapshot: `gcloud compute disks create ledgermesh-data --zone us-west1-b --source-snapshot <snapshot> --type pd-balanced`, then re-run `provision.sh up` and deploy. Data written after that snapshot is lost. |
| Wrong release deployed | Run **Roll back staging** with `previous` (§4.4). Migrations are not rolled back. |

## 10. Secrets and rotation

- The five database passwords (the fifth, `ledgermesh-staging-identity-db-password`, is for the Identity Service, LM-052) live only in Secret Manager. `render-env.sh` reads them at deploy time with the VM's service account and writes `/etc/ledgermesh/staging.env`, mode `0600`, owned by root. It never prints them. The file is never committed, copied into a log bundle, or baked into an image.
- No container can read the secrets itself: only Caddy is on a Docker network with internet egress, and the startup script installs a `DOCKER-USER` iptables rule that rejects container traffic to the metadata server `169.254.169.254`, so no container can obtain the VM service account's token (`stack.sh verify egress` checks both).
- Docker passes the passwords to containers as environment variables, so anyone with root or Docker access on the VM can read them: the named admins. The deploy service account used by the GitHub workflows has neither: it can only run the deploy agent as root, and the agent deploys only commits on `main` (§12).
- `WEB_SESSION_SECRET` signs the guest demo's session cookies. It is not in Secret Manager: `render-env.sh` generates it on the VM the first time and keeps it from the existing `staging.env` on every later render, so guest sessions survive a redeploy. To rotate it, delete its line from `/etc/ledgermesh/staging.env` and redeploy; every open guest session ends. `collect-logs` redacts it like the passwords.
- `LEDGERMESH_OPERATOR_TOKEN` and `LAB_ACCESS_CODE` (LM-058) are generated and kept the same way. The operator token protects the Coordinator's step-down route, which only the `lab` container calls over `backend`; it must differ from `WEB_SESSION_SECRET`. The lab access code unlocks the failure scenario lab (§15.1); `stack.sh lab-code` prints it. Rotate either by deleting its line and redeploying. `collect-logs` redacts both.
- The viewer login for Grafana and Jaeger is a bcrypt hash in the secret `ledgermesh-staging-viewer-password-hash`, read by `render-env.sh` like the passwords. How to create and rotate it is in §18.
- There is no GHCR token: the packages are public. If they become private, add a secret `ledgermesh-staging-ghcr-read-token` holding a token with only `read:packages`, grant the VM service account access to it, and run `docker login ghcr.io` from it before pulling (see `infra/IMAGES.md`, "Pulling from a staging host").

**Rotate a database password** (for example after it was printed by mistake):

```bash
NEW="$(openssl rand -hex 32)"
printf '%s' "$NEW" | gcloud secrets versions add ledgermesh-staging-wallet-db-password --data-file -
```

Then change the role's password inside that database and redeploy, because `POSTGRES_PASSWORD` is only applied when the data directory is first created. On the VM (`\password` prompts for the value without echoing it or saving it in shell history):

```bash
$DC exec wallet-db psql -U wallet -d wallet      # then: \password wallet
```

Then, from your laptop, redeploy the running release; it re-renders the env file and recreates the containers whose `DATABASE_URL` changed:

```bash
bash infra/staging/ci/remote.sh deploy <running sha> --actor <your GitHub login>
```

Between the `ALTER` and the redeploy the running containers still hold the old password, so do this while staging is idle.

Disable the old secret version afterwards (`gcloud secrets versions disable <n> --secret …`).

## 11. Admin access

- Admins are the `--admin-member` principals given to `provision.sh up`. Re-run it with an extra `--admin-member` to add one. They get:
  - `roles/iap.tunnelResourceAccessor` with the condition `destination.port == 22`;
  - `roles/compute.viewer`;
  - `roles/compute.osAdminLogin` on the VM (sudo through OS Login);
  - `roles/iam.serviceAccountUser` on `ledgermesh-staging-vm`.
- SSH is only through IAP: `gcloud compute ssh ledgermesh-staging --zone us-west1-b --tunnel-through-iap`. There are no SSH keys in project metadata (`block-project-ssh-keys=TRUE`) and port 22 is closed to the internet.
- To remove someone, delete those bindings in IAM.

## 12. GitHub `staging` environment

Creating an environment needs repository admin. **Sonali** creates it under **Settings → Environments → New environment** before the first LM-049 workflow run (otherwise GitHub creates it automatically with no branch rule):

| Setting | Value |
|---|---|
| Name | `staging` |
| Deployment branches and tags | **Selected branches and tags**, one rule: `main` |
| Required reviewers | None (deploys from `main` are automatic) |
| Variable `STAGING_URL` | `https://34-83-5-88.sslip.io` (from `provision.sh status`) |
| Variable `GCP_PROJECT_ID` | `ledgermesh-staging` |
| Variable `GCP_ZONE` | `us-west1-b` |
| Variable `STAGING_VM_NAME` | `ledgermesh-staging` |
| Variable `GCP_WORKLOAD_IDENTITY_PROVIDER` | `projects/618161215720/locations/global/workloadIdentityPools/github/providers/ledgermesh-github` (printed by `bootstrap-wif.sh`) |
| Variable `GCP_DEPLOY_SERVICE_ACCOUNT` | `ledgermesh-deployer@ledgermesh-staging.iam.gserviceaccount.com` |
| Secrets | None required. The workflow authenticates with OIDC; database passwords stay in Secret Manager. Optional: `STAGING_VIEWER_PASSWORD`, the Grafana and Jaeger viewer password, so the hosted smoke suite also checks the login (§18). Add `GHCR_READ_TOKEN` only if the packages become private. |

`bootstrap-wif.sh` creates the Workload Identity pool `github` and provider `ledgermesh-github`. The provider only accepts GitHub tokens whose claims match exactly:

```text
assertion.repository=='sonalilonkar1/LedgerMesh' && assertion.repository_id=='1370369282' && assertion.ref=='refs/heads/main' && assertion.environment=='staging'
```

so workflows from forks, pull requests and other branches cannot obtain Google credentials, and neither can a job on `main` that does not run in the `staging` environment (a scheduled job, an `issue_comment` or another `workflow_run` workflow). Every job that needs Google credentials declares `environment: staging`, which puts the `environment` claim into its token; the environment's `main`-only branch rule therefore also gates Google access.

### Deploy identity

The deploy service account `ledgermesh-deployer` is not root on the VM and cannot read a database password. It has exactly:

| Grant | Where | Why |
| --- | --- | --- |
| `roles/iam.workloadIdentityUser` | to the GitHub principal set, on the deploy SA | GitHub Actions in `staging` can impersonate it (condition above) |
| `roles/iap.tunnelResourceAccessor`, condition `destination.port == 22` | project | IAP SSH only |
| `roles/compute.viewer` | project | `gcloud compute ssh` reads the instance |
| `roles/compute.osLogin` | the VM only | log in as a normal user, **no sudo** |
| `roles/iam.serviceAccountUser` | the VM service account only | OS Login refuses every login to a VM that runs as a service account without `actAs` on it (sshd logs "does not have login permission"); see below |

It has no Secret Manager role, no `compute.osAdminLogin` and no `serviceAccountTokenCreator`, so it cannot read a secret or mint a token for the VM service account. Re-running `bootstrap-wif.sh` removes the `osAdminLogin` grant that earlier versions made.

`serviceAccountUser` (`actAs`) is the one grant on the VM service account, and it is strictly required: without it OS Login does not let the deployer onto the VM at all (verified on staging). `actAs` alone gives no access. It only matters together with a permission that attaches a service account to something the deployer controls (create or change a VM or template, set instance or project metadata, deploy Cloud Run, Cloud Functions or Cloud Build), and the deployer has none of those. It also does not include `getAccessToken`, `signBlob`, `signJwt` or key creation. `check-deploy-access.sh` asks Google (`testIamPermissions`) for all of these and fails if any is granted.

On the VM, `vm-startup.sh`:

- installs `deploy-agent.sh` (from the instance metadata `ledgermesh-deploy-agent`, which only admins can change) as `/usr/local/sbin/ledgermesh-deploy`, owned by root;
- writes `/etc/sudoers.d/ledgermesh-deploy`, checked with `visudo`, which lets only the deploy SA's OS Login user (`sa_<unique id>`, from the metadata `ledgermesh-deployer-user` that `bootstrap-wif.sh` sets) run that one program as root, with a reset environment:

  ```text
  Defaults!/usr/local/sbin/ledgermesh-deploy env_reset, !setenv
  sa_<unique id> ALL=(root) NOPASSWD: /usr/local/sbin/ledgermesh-deploy
  ```

- rejects TCP traffic to the metadata server `169.254.169.254` from every process that is not root (`iptables -A OUTPUT … -m owner ! --uid-owner 0 -j REJECT`), so a normal user on the VM cannot obtain the VM service account's token. Containers were already blocked (§10).

The agent accepts only `deploy`, `promote`, `rollback`, `resolve`, `status`, `logs` and `fixtures` (the hosted smoke suite's per-run rows, LM-050), each with fixed options whose values must match strict patterns (full SHAs, GitHub logins, `https://github.com/…` run URLs, image digests, smoke run ids). It never runs anything the caller uploads:

- `deploy <sha>` asks the GitHub compare API whether `<sha>` is on `main` of `sonalilonkar1/LedgerMesh` (it must be identical to or behind `main`), downloads that commit from GitHub itself, and runs its `infra/staging/deploy.sh`. A commit that is not on `main`, or a GitHub error, is refused before anything changes.
- Every other command runs `deploy.sh` from the bundle of the release that is running now (`/opt/ledgermesh/staging`, root-owned). Rollbacks can only go to releases recorded on the VM.
- `logs` writes the redacted log bundle to stdout; it never writes to a path the caller chooses.

So someone who steals the deploy credentials, or changes a `staging` workflow on `main`, can redeploy, promote or roll back commits that are already on `main`, and read redacted logs. They cannot run other commands as root, read `/etc/ledgermesh/staging.env`, read a secret or get the VM service account's token.

**Check it.** `check-deploy-access.sh` tries each of those paths as the deploy identity and fails if any one works: reading each secret, minting a VM service account token, any permission that reads a secret or uses the VM service account (`testIamPermissions` on the project, the VM and the VM service account), plain `sudo`, any other sudo command, and the metadata-server token on the VM. It also checks that the agent itself runs. An admin can run it by impersonating the deploy SA (needs `roles/iam.serviceAccountTokenCreator` on it for the duration):

```bash
bash infra/staging/check-deploy-access.sh \
  --impersonate ledgermesh-deployer@ledgermesh-staging.iam.gserviceaccount.com
```

How the LM-049 workflows use the environment:

- Every job that reaches the VM (`deploy`, `promote`, `rollback` in `deploy-staging.yml`, and `rollback-staging.yml`) declares `environment: {name: staging, deployment: false}`. That gives it the variables above and applies the `main`-only branch rule, without GitHub creating an automatic deployment, which would name the workflow's own commit rather than the one deployed. The workflows record the deployment themselves for the exact SHA (`infra/staging/ci/github-deployment.sh`, `deployments: write`): `in_progress`, then `success` with `STAGING_URL` after the smoke suite, or `failure`. The environment page therefore shows which commit is live. `github-deployment.sh` first creates the deployment with `ref` = the exact SHA. GitHub applies the environment's deployment branch rule to deployments created through the API too, and may reject a bare SHA because it is not the branch `main` ("is not allowed to deploy to staging due to environment protection rules"). In that case the script records the deployment against `ref: main` instead. The exact SHA is then in the deployment's description (`Deploy <sha12> to staging`) and in `payload.revision`, and the commit GitHub shows next to it is `main`'s tip when the deployment was created. For automatic deploys that is the same commit, because the gate deploys only `main`'s tip. For a manual deploy or rollback of an older commit, it is not. Any other API error fails the job.
- Custom deployment protection rules are not compatible with `deployment: false`; do not add one. Required reviewers would still apply, and would make every deploy wait for approval.
- The hosted smoke workflow (LM-050) also runs in `environment: {name: staging, deployment: false}` and is called with `id-token: write`: for `base_url` = `STAGING_URL` it authenticates as the same deploy service account and uses IAP SSH (`remote.sh fixtures` and `remote.sh status --expect`) to create its run fixtures and check the revision. It needs no extra variable, secret or IAM role. It must not join the `staging-deploy` concurrency group, because its caller holds it.
- The job permissions are declared in the workflows (`contents: read` by default; `actions: read` and `packages: read` for the gate; `id-token: write` and `deployments: write` only where needed), so the repository's default `GITHUB_TOKEN` setting does not need to change.

## 13. Teardown

```bash
bash infra/staging/provision.sh teardown --dry-run --confirm ledgermesh-staging \
  --billing-account <BILLING_ACCOUNT_ID> --admin-member user:<email> ...
bash infra/staging/provision.sh teardown --confirm ledgermesh-staging \
  --billing-account <BILLING_ACCOUNT_ID> --admin-member user:<email> ...
bash infra/staging/bootstrap-wif.sh teardown --confirm ledgermesh-staging
```

Teardown is safe to re-run: what is already gone, including an IAM binding someone removed by hand, is skipped. Any lookup error other than "not found" stops it with an error instead of reporting success while resources are still billed. It deletes the VM, the data disk **and all its data**, the snapshots, the snapshot schedule, the IP, firewall rules, subnet, VPC, secrets, the VM service account, the admins' project-level bindings and the budget. Take a snapshot or `pg_dump` first if anything should be kept. Deleted Workload Identity pools stay soft-deleted for 30 days. Then remove `STAGING_URL` from the GitHub environment and update this page.

## 14. Local validation

The same Compose file runs on a laptop with images built from the checkout (native architecture), placeholder passwords and Caddy's local CA:

```bash
cp infra/staging/.env.local.example infra/staging/.env.local   # gitignored
make staging-images-local    # build the four images, tag them ghcr.io/sonalilonkar1/ledgermesh-*:<HEAD sha>
make staging-local-up        # render artifacts/staging/staging.env, then stack.sh up
make staging-local-verify
curl --cacert artifacts/staging/data/caddy/data/caddy/pki/authorities/local/root.crt https://localhost/health
make staging-local-down      # data stays in artifacts/staging/data
make staging-local-reset     # deletes it
```

The deploy, rollback and release-record logic of §4 runs locally too, with the same `deploy.sh` and images already tagged on this machine (`--image-source local`; records in `artifacts/staging/data/releases`):

```bash
make staging-images-local                          # tags ghcr.io/sonalilonkar1/ledgermesh-*:<HEAD sha>
make staging-local-deploy                          # deploy.sh deploy <HEAD sha>, promoted when healthy
make staging-local-deploy STAGING_SHA=<other sha>  # any other locally tagged revision
make staging-local-status
make staging-local-rollback STAGING_TARGET=previous   # or last-known-good, or a SHA
```

The hosted smoke suite runs against the local stack as well; it needs the local CA file and its own fixtures (`make staging-local-fixtures RUN_ID=<id>`), see [tests/hosted/README.md](../../tests/hosted/README.md#running-it).

It needs host ports 80 and 443 free (`LEDGERMESH_HTTP_PORT` and `LEDGERMESH_HTTPS_PORT` override them, and `stack.sh --https-port` must match). Differences from the VM: images are not `linux/amd64` on Apple silicon, TLS uses Caddy's local CA, secrets come from a file instead of Secret Manager, and there is no cloud firewall or IAP.

## 15. Landing page and guest demo

The web app (`services/web`, LM-051) serves the public landing page at `/` and a guest demo at `/demo`: **Try Demo** gives the visitor a temporary guest account with 1,000 demo points, and they can redeem rewards with 2PC or a Saga and watch the status timeline. See [docs/web.md](../web.md).

- **Container:** `web` runs from the Coordinator image (every image holds every service's code) with `uvicorn services.web.app.main:app` on port 8080. It is on the `proxy` network only: Caddy reaches it, and it calls the Coordinator, Wallet and Catalog by their service names. It has no database, no Kafka and no egress.
- **Routes:** Caddy forwards only the routes in §2. The seeded-user console stays private, and Wallet's `PUT /v1/guest-wallets/{guest_id}` is reached only by the web app over `proxy`.
- **Sessions:** a signed, HTTP-only, `Secure`, `SameSite=Lax` cookie that lasts one hour. A guest sees only their own wallet and redemptions. New sessions are limited per client IP, and redemptions per session (10 a minute, 20 in all). Caddy replaces any `X-Forwarded-For` the client sends, so the per-IP limit uses the real client address. The limits and each guest's list of redemptions are kept in memory in the one `web` container, not in the cookie, so replaying an old cookie does not reset them.
- **Rewards:** staging is not seeded (§8), so `stack.sh up` runs `infra/staging/demo_rewards.py` inside the `catalog` container on every deploy, the same way as the smoke fixtures.
  - It creates four `demo-*` rewards (100 to 900 points) with 1,000,000 units each.
  - When one falls below 500,000 available units, it tops that reward back up to 1,000,000. Total and available stock grow by the same amount, so reserved units do not change.
  - It never touches another reward. `stack.sh demo-rewards` runs it by hand.
  - The demo's reward list hides the smoke suite's `smoke-*` test rewards.
- **Raw API:** The gateway has always exposed the raw API too (`POST /v1/redemptions` and `GET /wallet/v1/wallets/{user_id}`, LM-048). The demo's limits and guest isolation apply only to the web app's API, so someone calling the raw API directly is not held to them.
- **Guest data** expires with the session but is never deleted, because the invariant checks (LM-031) need every redemption's wallet records.
- **Rollback:** the Caddyfile and compose file are part of each release bundle (`deploy.sh`), so rolling back restores the matching web app and gateway routes.
- **Check:** `stack.sh verify health` fetches `https://<site>/` and expects the landing page.
- **Sign-in (LM-052):** `/signin` lets a visitor sign in with an email link; the guest demo never needs it. The web app forwards to `identity` (Coordinator image, port 8005, `backend` and `proxy` networks, 0.5 CPU and 256 MB), which has its own `identity-db` (0.5 CPU, 512 MB, data in `postgres/identity`) and is migrated by `stack.sh` with the other services. Every sign-in email goes to `mailpit` (pinned `v1.33.1`, 0.25 CPU, 128 MB, in-memory, no ports), whose UI Caddy serves at `/inbox/` behind the same viewer login as Grafana and Jaeger (§18). `stack.sh verify health` also checks that `/signin` is served and that `/inbox/` is `401` without the login. How it works and the demo script: [runbooks/signin-demo.md](../runbooks/signin-demo.md).

### 15.1 Failure scenario lab (LM-058)

`/lab` runs fixed failure scenarios against the real staging stack and shows the evidence: Saga duplicate and reorder (a Kafka command replayed), 2PC and Saga races (20 redemptions at once against one balance), and Coordinator failover (the leader steps down, the other Coordinator takes over with a larger fencing token, and a request with the old token gets 409). See [docs/web.md](../web.md#failure-scenario-lab-lm-058).

- **Container:** `lab` (`services.lab.app.main`, port 8090) runs from the Coordinator image. It is on `backend` (Kafka, to capture and replay commands) and `proxy` (the APIs). Caddy never routes to it; only the web app calls it.
- **Access:** anyone can read the page and past runs. Starting a run needs the access code: `sudo bash /opt/ledgermesh/staging/stack.sh lab-code` on the VM. Entering it sets a signed, HTTP-only, `SameSite=Strict` cookie for two hours. Codes are limited to 5 tries a minute per IP, starts to 3 a minute.
- **Limits:** one run at a time, then a 30 second cooldown. Each run makes a new `guest-*` wallet and uses only the `lab-sticker` and `lab-headphones` rewards, which `demo_rewards.py` keeps stocked and the demo hides.
- **Result:** `passed` only when every check passed and a successful invariant check (LM-031) that started after the run ended found no violations; `unverified` when no fresh invariant result came within 45 seconds; `failed` or `error` otherwise.
- **Traces:** each transaction links to `https://<site>/jaeger/trace/<trace_id>` (`LAB_TRACE_URL`), which opens behind the viewer login (§18).
- **Hosted check:** with `LEDGERMESH_HOSTED_BASE_URL=https://<site>`, `LEDGERMESH_HOSTED_LAB_CODE` (from `stack.sh lab-code`) and, for the trace check, `LEDGERMESH_HOSTED_VIEWER_PASSWORD` set in your shell, `uv run pytest tests/hosted/test_failure_lab.py` runs all five scenarios on staging (about ten minutes) and prints the run ids ([hosted suite](../../tests/hosted/README.md)). Keep the code out of issues, PRs, logs and screenshots.
- **Failover run:** the old leader stays out of the election for 30 seconds, then rejoins as follower. Coordinator requests during the switch can fail for a few seconds.
- **Runs** are kept in memory (the last 50); a redeploy clears them. Lab wallets and redemptions are kept like guest data.

## 16. Known limitations

- One VM in one zone: no high availability (ADR-002 §5).
- Inside its own PostgreSQL instance each service user owns its database, because the images run migrations with the runtime `DATABASE_URL`. Cross-service isolation is by separate instances and passwords (`verify db-isolation`). A separate migration role is a follow-up.
- Prepared-transaction age and count are checked by `stack.sh verify prepared-transactions` (it fails when the oldest is older than 300 s, configurable with `--prepared-max-age`), but there is no paging alert yet (`infra/README.md` asks for one).
- Logs stay on the VM in rotated `json-file` logs; there is no central log store. `collect-logs` produces a redacted bundle for sharing.
- Deploys are not zero-downtime: containers whose image changed are recreated in place, and Caddy is recreated on every new release (its Caddyfile path is in the release bundle). Certificates persist on the data disk.
- A rollback never migrates down, so every migration must work with the previous release (§4.1). A release that fails in its migration step leaves the schema at its last successful revision.
- The first deploy has nothing to roll back to (exit 22); fix forward or run **Roll back staging** once a good release exists.
- `deploy.sh status` and the deploy workflow check the running revision on the VM, because `/health` does not report one (`services/*/app/main.py`).
- The hosted smoke suite checks 2PC only through the guest demo (`tests/hosted/test_guest_demo.py`, LM-051): a public 2PC redemption is run by the Coordinator's recovery loop, not started directly, because the `execute-2pc` route is internal (tests/hosted/README.md). 2PC failure cases are covered by `make test-2pc-integration`.
- Hosted smoke fixture rows (`smoke-<run_id>-*` wallets and rewards, and the redemptions, operations and audit events made with them) accumulate: they are never deleted, because the history refers to them. They are a few rows per deploy; `make staging-local-reset` or a fresh data disk removes them.
- After quick successive merges only the newest pending deploy runs (GitHub concurrency); intermediate commits are skipped.
- `sslip.io` is a third-party DNS service. If it is unavailable the URL does not resolve, although the VM keeps running; a team-owned domain removes that dependency (ADR-002 §6).

## 17. Monitoring and alerting

LM-053 adds Prometheus, Alertmanager and two exporters to the stack. Nothing publishes a port; query them from the VM. What each alert means, who owns it, how to triage, silence and test is in [docs/runbooks/alerts.md](../runbooks/alerts.md).

| Container | Purpose |
|---|---|
| `prometheus` | scrapes the APIs, the Saga workers, the exporters and Alertmanager; evaluates the rules; keeps 7 days on `/var/lib/ledgermesh/prometheus` |
| `alertmanager` | groups, routes and emails alerts. It is the only container besides Caddy with internet egress, because it must reach the SMTP relay; the `DOCKER-USER` rule still blocks its traffic to the metadata server |
| `ops-exporter` | prepared-transaction age, Saga compensation backlog, Kafka lag, dependency health |
| `invariant-exporter` | the LM-031 correctness checker, as `ledgermesh_invariant_violations` |

The deploy downloads only `infra/staging`, so the rules and exporter code run from the mirror in `infra/staging/monitoring/`. After changing an original, run `make staging-monitoring-sync`; a test fails when a copy is stale.

- `stack.sh up` renders Alertmanager's config from the env file (`render_alerting`) and starts the monitoring tier. With no SMTP relay configured it still evaluates every rule but sends nothing, and says so.
- `stack.sh verify alerting` (also part of `verify all`) is a quiet readiness check: it reads state and never sends a notification.
- Configure email delivery with the six `ALERT_*` values described in [the runbook](../runbooks/alerts.md#configure-email-delivery-in-staging).
- `bash /opt/ledgermesh/staging/alert-drill.sh` is the controlled failure test (see the runbook).

## 18. Grafana and Jaeger

Staging runs the same Jaeger and Grafana as the local stack (LM-033 tracing and LM-034 dashboards): `jaegertracing/all-in-one:1.62.0` and `grafana/grafana:12.1.1`, with the local Grafana provisioning and the `ledgermesh-comparison` dashboard mirrored into `infra/staging/monitoring/grafana/` by `make staging-monitoring-sync`. Every API and Kafka consumer exports its spans to Jaeger with `OTEL_EXPORTER_OTLP_ENDPOINT=http://jaeger:4318`, as locally. SQL spans carry the statement text but never its parameters, and `/health` and `/metrics` are not traced ([tracing.md](../tracing.md)).

| Open | URL |
|---|---|
| Dashboards (LM-034) | `https://34-83-5-88.sslip.io/grafana/` |
| Traces in Grafana | Grafana, **Explore**, datasource **Jaeger** |
| Jaeger UI | `https://34-83-5-88.sslip.io/jaeger/` |

Both ask for one login: user `viewer` and the viewer password. Ask a team member for the password; it is never in Git, in a ticket or in the VM's files.

How access works:

- Caddy's `basic_auth` guards `/grafana` and `/jaeger` (and everything under them). Without the login the answer is 401 and nothing reaches Grafana or Jaeger. Every other path keeps the allowlist and the 404.
- Caddy strips the `Authorization` header before proxying. For Grafana it sets `X-WEBAUTH-USER` to the user it authenticated, overwriting anything the client sent, and Grafana's `auth.proxy` signs that user in as a **Viewer**: dashboards and Explore, nothing can be saved. Anonymous access, the login form, Grafana's own basic auth, sign up and the admin account are all off.
- Neither publishes a port, and both are only on the internal `backend` and `proxy` networks, so they have no internet egress.
- Jaeger keeps traces in memory only (at most 5,000; they are gone after a restart). Memory limits: Jaeger 768 MB, Grafana 384 MB. All containers together are limited to about 12 GB of the VM's 16 GB.
- `stack.sh verify health` checks that both paths answer 401 without the login. The hosted smoke suite checks the same, and with the `staging` environment secret `STAGING_VIEWER_PASSWORD` set it also logs in and checks the Viewer role, the dashboard and that Jaeger has Coordinator spans.

**Where the credential lives.** Only a bcrypt hash is stored, in the Secret Manager secret `ledgermesh-staging-viewer-password-hash`, which only the VM service account can read (the deploy identity cannot, and `check-deploy-access.sh` checks that). `render-env.sh` reads it at deploy time into `/etc/ledgermesh/staging.env` as `LEDGERMESH_VIEWER_PASSWORD_HASH` (single-quoted, because the hash contains `$`), and Caddy reads it from its environment. The secret is required: without it the deploy stops in the `env` phase.

**Create it once** (`provision.sh` does not, because a person has to choose the password). `htpasswd` prompts for the password, so it stays out of the shell history:

```bash
PROJECT=ledgermesh-staging
VM_SA="ledgermesh-staging-vm@$PROJECT.iam.gserviceaccount.com"
gcloud secrets create ledgermesh-staging-viewer-password-hash --project "$PROJECT" --quiet \
  --replication-policy automatic --labels app=ledgermesh,env=staging
htpasswd -nB -C 12 viewer | cut -d: -f2 | tr -d '\n' \
  | gcloud secrets versions add ledgermesh-staging-viewer-password-hash --project "$PROJECT" --quiet --data-file -
gcloud secrets add-iam-policy-binding ledgermesh-staging-viewer-password-hash --project "$PROJECT" --quiet \
  --member "serviceAccount:$VM_SA" --role roles/secretmanager.secretAccessor
```

`caddy hash-password` prints the same kind of hash if you have Caddy instead of `htpasswd`. Optionally store the plain password as the `staging` environment secret `STAGING_VIEWER_PASSWORD` in GitHub, so the hosted smoke suite also checks the login.

**Rotate it.** Add a new version with the `htpasswd` line above, then redeploy the running release so `render-env.sh` picks it up and Caddy is recreated with the new hash:

```bash
bash infra/staging/ci/remote.sh deploy <running sha> --actor <your GitHub login>
```

Then disable the old version (`gcloud secrets versions disable <n> --secret ledgermesh-staging-viewer-password-hash`), update `STAGING_VIEWER_PASSWORD` in GitHub if you set it, and share the new password with whoever needs it.
