# Sign-in on staging and how to demo it (LM-052)

Hosted staging lets people sign in with their email address and a one-time
link. No email is sent to a real mailbox: every sign-in email goes to a
private demo inbox (Mailpit) on the VM, and the presenter opens that inbox in
the browser to click the link. The guest demo at `/demo` works exactly as
before and never needs a sign-in.

## How it works on staging

```text
Browser ── https://<site>/signin ──> Caddy ──> web (BFF) ──> identity ──> identity-db
                                                                 │
                                                       SMTP :1025 (private network)
                                                                 v
Presenter ── https://<site>/inbox/ (basic auth) ──> Caddy ──> mailpit (demo inbox)
```

| Piece | Where | Notes |
|---|---|---|
| Sign-in page | `GET /signin` (web app) | One email field, **Send sign-in link**, and a signed-in view with email, role and **Sign out** |
| Link landing | `GET /auth/verify#token=…` (web app) | The token is in the URL fragment, so it never reaches a server or a log. The page removes it from the address bar and uses it only after **Sign in to LedgerMesh** is pressed, so a mail scanner cannot use it up |
| BFF API | `POST /api/auth/login-requests`, `POST /api/auth/verify`, `POST /api/auth/logout`, `GET /api/me` | The web app forwards to the Identity Service, sends the browser's IP for its rate limits, and keeps the session in its own `lm_session` cookie (`HttpOnly`, `Secure`, `SameSite=Lax`) |
| Identity Service | `identity` container, port 8005, private only | Runs from the Coordinator image. Its own PostgreSQL `identity-db`. Never reachable through Caddy |
| Demo inbox | `mailpit` container, UI under `/inbox/` | Pinned `axllent/mailpit:v1.33.1`, no host ports, keeps at most 200 messages in memory, so a restart empties it |

Identity refuses plain SMTP outside local and test. Staging sets
`IDENTITY_SMTP_DEMO_INBOX=true`, which the service accepts only with
`LEDGERMESH_ENV=staging`: the message travels only on the internal Docker
network to Mailpit and never leaves the VM. Everything else (single-use
hashed links, 15-minute expiry, rate limits, audit events, roles) is the
Identity Service as described in [authentication.md](../authentication.md).

The answer to a login request is always the same `202` with
"If this address can receive email, a sign-in link is on its way", whether or
not the address has signed in before, so the page cannot be used to find out
who has an account.

## Demo script

1. Open `https://34-83-5-88.sslip.io/signin` (or click **Sign in** in the top
   bar of the landing page or the demo).
2. Enter any address, for example `presenter@example.com`, and press
   **Send sign-in link**. The page shows the generic message.
3. In a second tab, open `https://34-83-5-88.sslip.io/inbox/`. The browser
   asks for a user name and password: user `viewer` and the viewer password,
   the same login as Grafana and Jaeger (below).
4. Open the newest message, **Your LedgerMesh sign-in link**, and click the
   link. It opens `/auth/verify` on the public site.
5. Press **Sign in to LedgerMesh**. The page now shows the email and the role
   (`User`; staging sets no `IDENTITY_OPERATOR_EMAILS`, so nobody is an
   operator there).
6. Optional: click the link again from the inbox. It is refused, because a
   link works once.
7. Press **Sign out**. Reloading `/signin` shows the form again.

Points worth saying out loud: the link is single use and expires in 15
minutes; only a SHA-256 hash of it is stored; the session cookie cannot be
read by JavaScript; and the guest demo did not change.

## The inbox credential

The inbox is behind Caddy's `basic_auth` with the same `viewer_login` snippet
as Grafana and Jaeger: user `viewer`, checked against the bcrypt hash in the
Secret Manager secret `ledgermesh-staging-viewer-password-hash`. There is one
login to hand to presenters and one to rotate; ask a team member for the
password. Where it lives, how to create it once and how to rotate it:
[deployment/staging.md §18](../deployment/staging.md#18-grafana-and-jaeger).

Without the login, `/inbox`, `/inbox/` and every Mailpit API path answer
`401`, and Caddy never forwards the `Authorization` header to Mailpit.
`stack.sh verify health` and the hosted smoke suite both check the `401`. With
the `staging` environment secret `STAGING_VIEWER_PASSWORD` set, the hosted
smoke suite also runs the whole flow: request a link, read it from the inbox,
sign in, use the link again (refused) and sign out.

## Troubleshooting

| Symptom | Check |
|---|---|
| `/signin` says "Sign-in is unavailable" | `identity` is down or unhealthy: `stack.sh ps`, `stack.sh logs identity`. The guest demo is unaffected. |
| No email in the inbox | `stack.sh logs identity` shows `login email delivery failed` with an exception type if SMTP failed; check that `mailpit` is healthy. A restart of `mailpit` empties the inbox. |
| `Too many requests` | Identity's limits: 5 links per address and 20 per IP in 15 minutes, 30 verify attempts per IP. Use another address, or wait. |
| The link says it is invalid | It was used, it expired after 15 minutes, or a newer link for the same address replaced it. Request a new one. |
| `/inbox/` keeps asking for a password | Wrong login. It is user `viewer` with the same password as `/grafana/`. |
