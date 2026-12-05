# Hosted staging runbook (LM-048)

Staging is a single Google Compute Engine VM that runs the LedgerMesh images with Docker Compose behind Caddy. The decision, alternatives and cost estimate are in [ADR-002](../architecture/ADR-002-hosted-staging.md). ADR-001 wins on any conflict.

| | |
|---|---|
| **URL** | **https://34-83-5-88.sslip.io** (static IP `34.83.5.88`; `provision.sh status` prints it). The same value is in the README and in the GitHub `staging` environment's `STAGING_URL` variable. |
| Project, region, zone | `ledgermesh-staging`, `us-west1`, `us-west1-b` |
| VM | `ledgermesh-staging`, `e2-standard-4`, Debian 12, `linux/amd64` |
| Data | Disk `ledgermesh-data`, mounted at `/var/lib/ledgermesh`, snapshot daily, 7-day retention |
| Budget | **Not created yet.** The person who provisioned it has no access to the project's billing account, so step 10 of `provision.sh up` failed. A billing-account admin should create the 50 USD budget (§3, step 10) in the console. |
| Files | `infra/staging/` (Compose file, Caddyfile and scripts) |

Automatic deployment from `main` is LM-049 and the hosted smoke suite is LM-050. This runbook covers provisioning and operating the environment by hand.

## Contents

1. [Architecture](#1-architecture)
2. [Public API](#2-public-api)
3. [Provision](#3-provision)
4. [Deploy a commit by hand](#4-deploy-a-commit-by-hand)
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

## 1. Architecture

```text
Internet ──TCP 80/443──▶ caddy ──proxy──▶ coordinator :8000, wallet :8001, catalog :8002, audit-ledger :8003, web :8080
        (edge: egress, Caddy only)   (internal)      │
                                         backend (internal: no egress, no ports)
                                                     │
              kafka :19092 ◀── coordinator-saga, wallet-saga, catalog-saga, audit-consumer
              coordinator-db, wallet-db, catalog-db, audit-ledger-db (PostgreSQL 17, :5432)
```

- **Firewall:** only TCP 80 and 443 are open to the internet. TCP 22 is open only to Google's IAP range `35.235.240.0/20`. The VM uses its own VPC, `ledgermesh-staging`, not the `default` network.
- **Containers** (`infra/staging/compose.yaml`): Kafka, four PostgreSQL databases, four APIs, four Kafka consumers, the web app (landing page and guest demo, §15) and Caddy. Only Caddy has host ports. Every container has `restart: unless-stopped`, CPU and memory limits, and `json-file` logs capped at 5 × 10 MB.
- **Images:** `ghcr.io/sonalilonkar1/ledgermesh-<service>:<full commit sha>` ([IMAGES.md](../../infra/IMAGES.md)). The four consumers run the same images with a different command (`python -m services.<service>.app.saga_worker`, `python -m services.audit_ledger.app.event_worker`).
- **Data** on the persistent disk:

  | Path under `/var/lib/ledgermesh` | Contents |
  |---|---|
  | `kafka/` | Kafka log directory (owned by UID 1000, the `apache/kafka` user) |
  | `postgres/<service>/` | One PostgreSQL data directory per service |
  | `caddy/data`, `caddy/config` | Certificates and the ACME account, kept so restarts do not request new certificates |
  | `releases/`, `deploy-logs/` | Reserved for LM-049 release records |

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
6. Creates the four secrets `ledgermesh-staging-{coordinator,wallet,catalog,audit-ledger}-db-password`. If a secret has no enabled version, it adds a random 64-hex-character value (`openssl rand -hex 32`), piped straight to Secret Manager and never printed. The VM service account gets `secretAccessor` on each of these four secrets only.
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

## 4. Deploy a commit by hand

LM-049 automates this. By hand, pick a commit on `main` whose **Service images** workflow published all four images (`infra/IMAGES.md`).

```bash
SHA=<full 40-character commit sha>
ZONE=us-west1-b

# Copy this checkout's infra/staging to the VM.
gcloud compute scp --recurse --tunnel-through-iap --zone "$ZONE" \
  infra/staging ledgermesh-staging:/tmp/ledgermesh-staging
gcloud compute ssh ledgermesh-staging --zone "$ZONE" --tunnel-through-iap
```

On the VM:

```bash
sudo install -d -m 0755 /opt/ledgermesh
sudo rm -rf /opt/ledgermesh/staging
sudo mv /tmp/ledgermesh-staging /opt/ledgermesh/staging

# Secrets from Secret Manager -> /etc/ledgermesh/staging.env (root only, 0600).
sudo bash /opt/ledgermesh/staging/render-env.sh

sudo bash /opt/ledgermesh/staging/stack.sh --sha "$SHA" up
```

`stack.sh up`:

1. starts Kafka and the four databases and waits until they are healthy;
2. checks `max_prepared_transactions > 0` on every database;
3. runs `alembic upgrade head` for each service in a one-off container of that service's image, with that service's own `DATABASE_URL`;
4. runs the LM-018 topic bootstrap (`ledgermesh-topics --bootstrap-servers kafka:19092 --replication-factor 1`, the messaging library's console script for `ledgermesh_messaging.topics`) and checks the 15 topics;
5. starts the APIs and Caddy with `docker compose up --wait` (bounded by `--wait-timeout`, default 300 s), then the four workers (Compose's `--wait` rejects containers whose health check is disabled, so they are checked by `verify workers` instead);
6. runs every check in [§5](#5-verify).

It stops at the first failure. Running it again for the same SHA is safe: migrations and the topic bootstrap are no-ops, and Compose leaves unchanged containers alone.

Migrations must stay backward compatible with the previous image (add first, remove in a later release), because the previous image cannot run against, or migrate down from, a schema revision it does not know.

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
$S logs --follow coordinator-saga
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
| Redemptions stay `REQUESTED` | `coordinator-saga` logs and consumer-group lag |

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
| VM deleted or broken | The data disk survives (`auto-delete=no`). Re-run `provision.sh up` (it recreates the VM and attaches the existing disk; the startup script finds the filesystem and does not format it), then deploy the last known good SHA as in §4. |
| Data disk lost or corrupted | Create a disk from the newest snapshot: `gcloud compute disks create ledgermesh-data --zone us-west1-b --source-snapshot <snapshot> --type pd-balanced`, then re-run `provision.sh up` and deploy. Data written after that snapshot is lost. |
| Wrong release deployed | Deploy the previous SHA as in §4 (LM-049 automates rollback). Migrations are not rolled back. |

## 10. Secrets and rotation

- The four database passwords live only in Secret Manager. `render-env.sh` reads them at deploy time with the VM's service account and writes `/etc/ledgermesh/staging.env`, mode `0600`, owned by root. It never prints them. The file is never committed, copied into a log bundle, or baked into an image.
- No container can read the secrets itself: only Caddy is on a Docker network with internet egress, and the startup script installs a `DOCKER-USER` iptables rule that rejects container traffic to the metadata server `169.254.169.254`, so no container can obtain the VM service account's token (`stack.sh verify egress` checks both).
- Docker passes the passwords to containers as environment variables, so anyone with root or Docker access on the VM can read them: the named admins. The deploy service account used by the GitHub workflows has neither: it can only run the deploy agent as root, and the agent deploys only commits on `main` (§12).
- `WEB_SESSION_SECRET` signs the guest demo's session cookies. It is not in Secret Manager: `render-env.sh` generates it on the VM the first time and keeps it from the existing `staging.env` on every later render, so guest sessions survive a redeploy. To rotate it, delete its line from `/etc/ledgermesh/staging.env` and redeploy; every open guest session ends. `collect-logs` redacts it like the passwords.
- There is no GHCR token: the packages are public. If they become private, add a secret `ledgermesh-staging-ghcr-read-token` holding a token with only `read:packages`, grant the VM service account access to it, and run `docker login ghcr.io` from it before pulling (see `infra/IMAGES.md`, "Pulling from a staging host").

**Rotate a database password** (for example after it was printed by mistake):

```bash
NEW="$(openssl rand -hex 32)"
printf '%s' "$NEW" | gcloud secrets versions add ledgermesh-staging-wallet-db-password --data-file -
```

Then on the VM, change the role's password inside that database and redeploy, because `POSTGRES_PASSWORD` is only applied when the data directory is first created. `\password` prompts for the value without echoing it or saving it in shell history:

```bash
$DC exec wallet-db psql -U wallet -d wallet      # then: \password wallet
sudo bash /opt/ledgermesh/staging/render-env.sh
sudo bash /opt/ledgermesh/staging/stack.sh --sha <running sha> up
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
| Secrets | None. The workflow authenticates with OIDC; database passwords stay in Secret Manager. Add `GHCR_READ_TOKEN` only if the packages become private. |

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

The agent accepts only `deploy`, `promote`, `rollback`, `resolve`, `status` and `logs`, each with fixed options whose values must match strict patterns (full SHAs, GitHub logins, `https://github.com/…` run URLs, image digests). It never runs anything the caller uploads:

- `deploy <sha>` asks the GitHub compare API whether `<sha>` is on `main` of `sonalilonkar1/LedgerMesh` (it must be identical to or behind `main`), downloads that commit from GitHub itself, and runs its `infra/staging/deploy.sh`. A commit that is not on `main`, or a GitHub error, is refused before anything changes.
- Every other command runs `deploy.sh` from the bundle of the release that is running now (`/opt/ledgermesh/staging`, root-owned). Rollbacks can only go to releases recorded on the VM.
- `logs` writes the redacted log bundle to stdout; it never writes to a path the caller chooses.

So someone who steals the deploy credentials, or changes a `staging` workflow on `main`, can redeploy, promote or roll back commits that are already on `main`, and read redacted logs. They cannot run other commands as root, read `/etc/ledgermesh/staging.env`, read a secret or get the VM service account's token.

**Check it.** `check-deploy-access.sh` tries each of those paths as the deploy identity and fails if any one works: reading each secret, minting a VM service account token, any permission that reads a secret or uses the VM service account (`testIamPermissions` on the project, the VM and the VM service account), plain `sudo`, any other sudo command, and the metadata-server token on the VM. It also checks that the agent itself runs. An admin can run it by impersonating the deploy SA (needs `roles/iam.serviceAccountTokenCreator` on it for the duration):

```bash
bash infra/staging/check-deploy-access.sh \
  --impersonate ledgermesh-deployer@ledgermesh-staging.iam.gserviceaccount.com
```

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

It needs host ports 80 and 443 free (`LEDGERMESH_HTTP_PORT` and `LEDGERMESH_HTTPS_PORT` override them, and `stack.sh --https-port` must match). Differences from the VM: images are not `linux/amd64` on Apple silicon, TLS uses Caddy's local CA, secrets come from a file instead of Secret Manager, and there is no cloud firewall or IAP.

## 15. Landing page and guest demo

The web app (`services/web`, LM-051) serves the public landing page at `/` and a guest demo at `/demo`: **Try Demo** gives the visitor a temporary guest account with 1,000 demo points, and they can redeem rewards with 2PC or a Saga and watch the status timeline. See [docs/web.md](../web.md).

- **Container:** `web` runs from the Coordinator image (every image holds every service's code) with `uvicorn services.web.app.main:app` on port 8080. It is on the `proxy` network only: Caddy reaches it, and it calls the Coordinator, Wallet and Catalog by their service names. It has no database, no Kafka and no egress.
- **Routes:** Caddy forwards only the routes in §2. The seeded-user console stays private, and Wallet's `PUT /v1/guest-wallets/{guest_id}` is reached only by the web app over `proxy`.
- **Sessions:** a signed, HTTP-only, `Secure`, `SameSite=Lax` cookie that lasts one hour. A guest sees only their own wallet and redemptions. New sessions are limited per client IP, and redemptions per session (10 a minute, 20 in all). Caddy replaces any `X-Forwarded-For` the client sends, so the per-IP limit uses the real client address. The limits are kept in memory in the one `web` container.
- **Guest data** expires with the session but is never deleted, because the invariant checks (LM-031) need every redemption's wallet records.
- **Check:** `stack.sh verify health` fetches `https://<site>/` and expects the landing page.

## 16. Known limitations

- One VM in one zone: no high availability (ADR-002 §5).
- Inside its own PostgreSQL instance each service user owns its database, because the images run migrations with the runtime `DATABASE_URL`. Cross-service isolation is by separate instances and passwords (`verify db-isolation`). A separate migration role is a follow-up.
- Prepared-transaction age and count are checked by `stack.sh verify prepared-transactions` (it fails when the oldest is older than 300 s, configurable with `--prepared-max-age`), but there is no paging alert yet (`infra/README.md` asks for one).
- Logs stay on the VM in rotated `json-file` logs; there is no central log store. `collect-logs` produces a redacted bundle for sharing.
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
