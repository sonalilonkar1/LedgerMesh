# Web interface (LM-011, LM-051)

The web app has three pages:

| Page | What |
|---|---|
| `/` | The public landing page: what LedgerMesh does, and a **Try Demo** button |
| `/demo` | The guest demo: a temporary guest account with 1,000 demo points. Redeem rewards with **Two-Phase Commit** or a **Saga**, and watch each redemption's status and timeline |
| `/console` | The developer console: pick one of the seeded users and redeem as them. Not public in staging |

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
