# Web interface (LM-011, LM-051)

The web app has four pages:

| Page | What |
|---|---|
| `/` | The public landing page: what LedgerMesh does, and a **Try Demo** button |
| `/demo` | The guest demo: a temporary guest account with 1,000 demo points. Redeem rewards with **Two-Phase Commit** or a **Saga**, and watch each redemption's status and timeline |
| `/console` | The developer console: pick one of the seeded users and redeem as them. Not public in staging |
| `/lab` | The failure scenario lab (LM-058): run a fixed failure against the real stack and see the evidence. See [below](#failure-scenario-lab-lm-058) |

```bash
make infra-up
```

Then open **http://localhost:8080** (`WEB_PORT` changes the port). In hosted staging the landing page and demo are at `https://<site>/`; see [staging §15](deployment/staging.md#15-landing-page-and-guest-demo).

- **2PC** redemptions are driven by the Coordinator's recovery loop, which is enabled in Compose.
- **Saga** redemptions also need the Saga workers running: `make run-coordinator-saga`, `make run-wallet-saga` and `make run-catalog-saga`.
- The user list is the LM-006 seed users. For a fresh start, run `LEDGERMESH_ENV=local make db-baseline`.

## How it is built

`services/web` is a small FastAPI app:

| Path | What |
|---|---|
| `/`, `/demo`, `/console` and `/static/*` | the pages: plain HTML, CSS and JavaScript, with no build step |
| `GET /api/users/{user_id}/wallet` | Wallet balance |
| `GET /api/rewards` | Catalog rewards in stock |
| `POST /api/redemptions` | create a redemption (`coordination_mode`: `two_phase_commit` or `saga`); the page sends a new `Idempotency-Key` per click |
| `GET /api/redemptions/{transaction_id}` | the redemption's status and its full transition timeline |

The browser only talks to this app, which calls the services for it, so service addresses come from configuration (`WALLET_URL`, `CATALOG_URL`, `COORDINATOR_URL`) and no cross-origin setup is needed.

The page **never stops following an unfinished redemption**. It checks every second, and after three minutes it keeps going every five seconds, with a "still processing" note and a **Check now** button, because a Saga waiting on retries or a 2PC redemption waiting for recovery can take that long. A failed check is retried rather than ending the tracking. There is only ever **one polling loop**: at most one status request runs at a time, **Check now** is disabled while one is running, and pressing it between checks replaces the scheduled check instead of adding another. Starting a new redemption replaces the old loop, and a late answer for the old one is ignored. The rules and the loop (`nextPoll`, `createPoller`) are in `static/polling.js`, tested by `services/web/tests/polling.test.mjs`, which runs with Node.

The page doesn't hard-code the list of states. Final states are shown as succeeded (`COMMITTED`, `COMPLETED`) or failed (`ABORTED`, `FAILED`, `COMPENSATED`), and anything else as in progress, so a new Coordinator state needs no UI change. Everything from the API is inserted as text, never as HTML.

## Guest demo

**Try Demo** starts a guest session. There is no sign-up and no server-side session store:

| Path | What |
|---|---|
| `POST /api/guest-sessions` | new guest id (`guest-` and 32 hex digits) and a wallet with 1,000 points; sets the session cookie |
| `GET /api/guest-sessions/current` | this guest's balance, redemptions, redemptions left and time left |
| `DELETE /api/guest-sessions/current` | end the session (clears the cookie) |
| `POST /api/demo/redemptions` | redeem as this guest (`reward_id`, `quantity` 1 to 5, `coordination_mode`) |
| `GET /api/demo/redemptions/{transaction_id}` | status and timeline, only for this guest's own redemptions |

- The session lives in the `ledgermesh_guest` cookie: HTTP-only, `SameSite=Lax`, signed with HMAC-SHA256 using `WEB_SESSION_SECRET`. It holds only the guest id and the expiry, so a visitor cannot change them or claim another guest's id. Anything else gets **401**.
- The web app itself keeps each guest's list of redemptions, in memory, not the cookie. Replaying an old cookie therefore cannot reset the 20-redemption limit. Each redemption reserves its slot before it is sent, so redemptions made at the same time (two tabs, two buttons) are all kept and still share the limit. A retried request with the same `Idempotency-Key` counts once, and a request the Coordinator rejects does not use a slot up. If the web app restarts, open sessions stay valid, but their list of redemptions starts empty.
- The session lasts an hour. Guest records are then unreachable, but not deleted: the invariant checks (LM-031) need every redemption's wallet records.
- Rate limits, in memory per process: 10 new sessions a minute per client IP, 10 redemptions a minute per session and 20 per session in all. Over a limit the API answers **429** with `Retry-After`.
- The console's endpoints refuse guest ids, so a guest's data is reachable only through their own cookie.
- Wallet creates the guest wallet with `PUT /v1/guest-wallets/{guest_id}`. It is idempotent and never public.
- `GET /api/rewards` hides the hosted smoke suite's test rewards (`smoke-*`). In staging the demo's own rewards (`demo-*`) are created on every deploy; see [staging §15](deployment/staging.md#15-landing-page-and-guest-demo).
- The gateway has always exposed the raw API too (`POST /v1/redemptions` and `GET /wallet/v1/wallets/{user_id}`, LM-048). The demo's limits and guest isolation apply only to the web app's API, so someone calling the raw API directly is not held to them.

| Setting | Default | |
|---|---|---|
| `WEB_SESSION_SECRET` | random per process in `local` and `test` | at least 32 characters; **required** in any other environment |
| `WEB_COOKIE_SECURE` | `false` | `true` behind HTTPS (staging) |
| `WEB_GUEST_SESSION_SECONDS` | `3600` | session length |
| `WEB_GUEST_MAX_REDEMPTIONS` | `20` | redemptions per session |
| `WEB_GUEST_SESSIONS_PER_IP_PER_MINUTE` | `10` | |
| `WEB_GUEST_REDEMPTIONS_PER_MINUTE` | `10` | per session |

Locally, Saga redemptions in the demo need the Saga workers running, the same as the console (see above).

## Failure scenario lab (LM-058)

`/lab` lets a visitor start one of five fixed failure scenarios against the running stack and watch what happens. Nothing is typed in except the access code: no free-form fault, no chosen user, no chosen topic.

| Scenario | Fault | Passes when |
|---|---|---|
| Saga duplicate | the run's "deduct points" command on `wallet.commands` is sent again with the same event id | the redemption is `COMPLETED`, points are deducted once, no transition repeats |
| Saga reorder | two Saga redemptions of the same reward; after the Catalog handled both "reserve" commands on `catalog.commands`, copies are sent again, newer first | both `COMPLETED`, no state moves backward or repeats, points deducted once per redemption |
| 2PC race | 20 2PC redemptions of `lab-headphones` (600) at once on a 1,000-point wallet | exactly 1 `COMMITTED`, the rest fail cleanly, balance 400, stock down by one |
| Saga race | the same with Sagas | exactly 1 `COMPLETED`, the rest fail cleanly, balance 400, stock down by one |
| Coordinator failover | a 2PC redemption is started, then the leader Coordinator gives up its etcd lease and stays out of the election for 30 s | the other Coordinator leads with a larger fencing token, the in-flight redemption finishes, a new one commits, and the Wallet rejects the old token with 409 |

Every run creates its own new `guest-*` wallet with 1,000 points and uses only the `lab-sticker` and `lab-headphones` rewards, which the demo's reward list hides.

**Result.** A run ends as:
- `passed`: every check passed, and a successful invariant check (LM-031) that **started after the run ended** found no violations. A check that was already running when the run ended does not count, even if it finished later: it may have read the databases before the run's last writes. The exporter publishes both times (`ledgermesh_invariant_check_last_success_started_timestamp_seconds` and `..._last_success_timestamp_seconds`), and the page shows them with the run's end time;
- `unverified`: the checks passed, but no fresh invariant result came within 45 seconds;
- `failed`: a check failed or the invariant check found violations;
- `error`: the run could not be carried out (a service unavailable, the Kafka message never seen). The invariants are then marked skipped.

The page shows the fault that was injected, each check with its expected and actual value, the transactions with their final states and links to their traces (when `LAB_TRACE_URL` is set), the invariant result, the step log, and recent runs.

**How it is built.** The runs happen in a separate internal service, `services/lab` (port 8090), never exposed by the gateway. The web app forwards to it:

| Web app path | What |
|---|---|
| `GET /api/lab` | the scenarios, and whether this browser may start runs |
| `POST /api/lab/access`, `DELETE /api/lab/access` | enter the access code (sets the `ledgermesh_lab` cookie: signed, HTTP-only, `SameSite=Strict`, two hours), or forget it |
| `POST /api/lab/runs` | start a run (`{"scenario_id": ...}`); needs the cookie. **429** with `Retry-After` while a run is going or for 30 s after one |
| `GET /api/lab/runs`, `GET /api/lab/runs/{run_id}` | recent runs and one run's evidence; public |

- One run at a time across all visitors, then a 30 s cooldown. Runs are kept in memory (the last 50).
- 5 code attempts and 3 run starts a minute per client IP.
- The replays use Kafka directly: the lab reads the run's own message (filtered by its wallet's key), sends a copy, and waits until the consumer group has committed past it.
- The failover scenario calls the Coordinator's `POST /internal/v1/leadership/step-down` ([leadership](leadership.md#step-down-lm-058)) with the operator token.
- The page polls a running run with `setTimeout`, slowing down the longer it runs. The display rules are in `static/lab-view.js`, tested by `services/web/tests/lab.test.mjs`.

| Setting | Where | |
|---|---|---|
| `LAB_URL` | web | the lab service. Unset: the page says the lab is off |
| `LAB_ACCESS_CODE` | web | at least 12 characters. **Required** outside `local` and `test`; locally, unset means no code is needed |
| `COORDINATOR_URL` | web | may list several Coordinators, comma-separated; the web app tries the next on 503 or a connection error |
| `LAB_COORDINATOR_URLS` | lab | `name=url,...` for every Coordinator |
| `LEDGERMESH_OPERATOR_TOKEN` | lab, coordinator | protects the step-down route outside `local` and `test` |
| `LAB_INVARIANTS_URL` | lab | the invariant exporter's `/metrics` |
| `LAB_TRACE_URL` | lab | optional trace link template containing `{trace_id}` |
| `KAFKA_BOOTSTRAP_SERVERS`, `WALLET_URL`, `CATALOG_URL` | lab | |

**Locally:** the failover scenario needs leadership on and both Coordinators (`docker compose -f infra/compose.yaml --profile leadership-demo up -d`), the Saga scenarios need the Saga workers, and every scenario needs the invariant exporter (`make metrics-invariants`) and the lab rewards. Then run `make run-lab` and start the web app with `LAB_URL=http://localhost:8090`. In staging see [staging §15.1](deployment/staging.md#151-failure-scenario-lab-lm-058).

## Sign in (LM-052)

`/signin` lets a visitor sign in with an emailed one-time link; the top bar of the landing page and the demo links to it. The guest demo never needs it. The app forwards to the Identity Service ([authentication.md](authentication.md)) at `IDENTITY_URL` (default `http://localhost:8005`):

| Route | Forwards to | Notes |
|---|---|---|
| `GET /signin`, `GET /auth/verify` | | The same page (`signin.html`, `signin.js`). The emailed link opens `/auth/verify#token=…`; the page removes the token from the address bar and uses it only when **Sign in to LedgerMesh** is pressed |
| `POST /api/auth/login-requests` | `POST /v1/auth/login-requests` | Always the same `202` message |
| `POST /api/auth/verify` | `POST /v1/auth/verify` | Copies Identity's session into this app's `lm_session` cookie: `HttpOnly`, `SameSite=Lax`, `Secure` with `WEB_COOKIE_SECURE=true` |
| `GET /api/me` | `GET /v1/me` | Email, role and session expiry; `401` (and the stale cookie cleared) when signed out |
| `POST /api/auth/logout` | `POST /v1/auth/logout` | Revokes the session and clears the cookie |

The auth `POST`s accept only `application/json`. The browser's IP goes to Identity in `X-Forwarded-For` for its rate limits. When Identity is unreachable these routes answer `503 Sign-in is unavailable`; nothing else in the app changes. On staging the emails go to a demo inbox: [runbooks/signin-demo.md](runbooks/signin-demo.md).

## Errors

The browser only ever sees a short `{"title", "detail"}`:

| What happened | The user sees |
|---|---|
| a service rejected the request (4xx), e.g. insufficient points or an idempotency conflict | that service's own title and detail, nothing else from its response |
| invalid input (bad mode, quantity < 1, malformed id) | "Invalid request: please check ..." naming the fields |
| a service failed (5xx), timed out or is unreachable | "*Service* is unavailable. Please try again in a moment." |
| anything unexpected in this app | "Something went wrong. Please try again in a moment." |

Stack traces and internal details are written to this app's log, never to the response.

## Tests

`services/web/tests/test_web.py` replaces the services with `httpx.MockTransport`, and covers:
- the page and its assets;
- balance and rewards;
- redemptions in both modes, with idempotency keys;
- status plus timeline;
- input validation;
- forwarded problems, hidden 5xx bodies, unreachable services, and unexpected errors with no trace or secrets in the response.

`services/web/tests/test_guest.py` covers the guest demo: signed and tampered cookies, expiry, one guest unable to read another's wallet or redemptions, the rate limits and the redemption cap (including a replayed cookie, concurrent redemptions and retries), the required secret outside local and test, and the happy path from **Try Demo** to a finished redemption.

`services/web/tests/test_lab.py` covers the lab pages and routes: the access code and cookie, the rate limits, input checks, failover between Coordinators, and hiding `lab-*` rewards. `services/lab/tests/test_lab.py` covers the lab service with fake services: each scenario's pass and fail paths, the run store's single run and cooldown, and the invariant freshness rule, including a check that overlaps the run's end. `tests/hosted/test_failure_lab.py` checks the lab on a deployed site, and with `LEDGERMESH_HOSTED_LAB_CODE` runs all five scenarios there ([hosted suite](../tests/hosted/README.md)).
