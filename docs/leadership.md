# Coordinator leadership (LM-038)

Compose runs a three-member etcd cluster. The Coordinator competes for the
linearizable key `/ledgermesh/coordinator/leader`, attached to a renewable
lease. Only an instance that both holds the local lease state and confirms
ownership with a linearizable etcd read may accept `POST /v1/redemptions`.
When renewal or the ownership check fails, that process immediately steps down
and returns `503 Service Unavailable` for new redemption requests. Existing
redemptions and recovery remain durable in PostgreSQL and continue to be
handled by the existing recovery workflow.

When `COORDINATOR_LEADERSHIP_ENABLED=true`, the API process starts the Saga
starter, result consumers, and outbox publisher only while it holds the lease.
Do not start a separate `make run-coordinator-saga` process in that mode: it
would not share the API process's lease identity. With leadership disabled, the
standalone local Saga worker continues to work as before.

## Local validation

```bash
make infra-up
make etcd-smoke
curl -s http://localhost:8000/metrics | grep -E 'ledgermesh_coordinator_leader|ledgermesh_etcd_quorum_available'
```

To demonstrate a second Coordinator process, start it with
`docker compose -f infra/compose.yaml --profile leadership-demo up -d coordinator-follower`.
Only one of `localhost:8000` and `localhost:8004` should accept `POST
/v1/redemptions`; the other should return 503. Remove the demo process with
`docker compose -f infra/compose.yaml --profile leadership-demo stop coordinator-follower`.

The metrics are `ledgermesh_coordinator_leader` and
`ledgermesh_etcd_quorum_available`. Leadership and quorum changes are also
logged. Stop one etcd member and confirm the cluster retains quorum and the
Coordinator remains leader; stop two and confirm the Coordinator reports
quorum unavailable, steps down, and rejects new redemptions. Restore members
and confirm a Coordinator can acquire the lease again.

## Configuration

| Variable | Default | Meaning |
|---|---:|---|
| `COORDINATOR_LEADERSHIP_ENABLED` | `false` | Enables lease-backed admission. Compose sets this to `true`. |
| `ETCD_ENDPOINTS` | local host endpoints | Comma-separated etcd v3 HTTP gateway URLs; use all three in Compose. |
| `COORDINATOR_LEADER_TTL_SECONDS` | `9` | Lease lifetime. Must be at least 3 seconds. |
| `COORDINATOR_LEADER_RENEW_INTERVAL_SECONDS` | `2` | Keepalive interval; must be positive and below TTL. |
| `ETCD_REQUEST_TIMEOUT_SECONDS` | `1` | Per-endpoint timeout so network partitions cannot hang renewal indefinitely. |

The local setting remains opt-in outside Compose so unit tests and standalone
development do not require etcd. Do not enable leadership in a deployment
without configuring the full etcd endpoint set and persistent member storage.
This local cluster uses plaintext HTTP and is for development only; production
must use authenticated TLS and protected etcd endpoints.

The leadership gauges register in LM-034's shared Prometheus registry and are
served alongside application metrics by the Coordinator's existing `/metrics`
route.

## Step-down (LM-058)

Two routes let something outside the Coordinator see and change who leads:

| Route | What |
|---|---|
| `GET /leadership` | `200` with `{"leader": true, "fencing_token": ...}` on the leader, `503` on a follower or with leadership disabled. A load balancer can use it as a health check to send traffic only to the leader |
| `POST /internal/v1/leadership/step-down` | body `{"hold_seconds": 1..60}`. The leader revokes its etcd lease and does not try to win the election again for that long, so another Coordinator takes over. A follower answers `409`. Outside `local` and `test` it needs the `X-LedgerMesh-Operator-Token` header to match `LEDGERMESH_OPERATOR_TOKEN`, like every `/internal` route; otherwise it returns 404 |

After the hold the old leader rejoins as a follower. The new leader's fencing
token is its own key's `create_revision`, so it is always larger, and the
Wallet rejects a request carrying the old token with `409` before it looks up
the transaction. The failure scenario lab's failover run uses this route
([web interface](web.md#failure-scenario-lab-lm-058)).

## Staging

Staging (LM-058) runs a single etcd node with its data on the persistent disk
and two Coordinators, `coordinator` and `coordinator-b`, with leadership on. Caddy
routes Coordinator traffic to whichever one answers `GET /leadership` with 200.
The Coordinator's Saga worker runs inside the leader's API process, so there is
no separate Saga container. One etcd node gives real failover between the two
Coordinators but no etcd quorum tolerance, and the etcd data must be kept: a
fresh etcd restarts the revision count, so its tokens would be smaller than the
Wallet's high-water mark. See [staging §1](deployment/staging.md#1-architecture).

## LM-040 minority-partition test

Run the end-to-end partition test against the local Compose stack (it starts
the Coordinator, its follower, Wallet and Catalog, and seeds the baseline data):

```bash
make etcd-minority-smoke
```

The script:

1. Finds the Coordinator holding the lease and records its fencing token (the
   leader key's etcd `create_revision`).
2. Detaches the Wallet from the backend network and creates a 2PC redemption
   for `user-alice` / `reward-coffee`. The leader's prepare fails, it durably
   decides abort, and the abort cannot be delivered, so the redemption stays
   `ABORT_DECIDED`. The script checks that state before going on. No test hook
   in the services is needed to hold it there.
3. Disconnects the leader container from the backend network, cutting it off
   from all three etcd members. While it is still disconnected, it probes the
   isolated Coordinator from inside its container: `/metrics` must report
   `ledgermesh_coordinator_leader 0` and `POST /v1/redemptions` must return
   HTTP 503. A Coordinator that exits on lease loss also passes.
4. Checks the follower reports `leader=1` with a strictly larger fencing token.
5. Reattaches the Wallet. The new leader must finish the in-flight redemption as
   `ABORTED` with exactly one terminal transition, and Wallet must record it as
   `ABORTED`.
6. Creates a fresh redemption on the new leader, which must reach `COMMITTED`.
   Its prepare carries the new token, so Wallet's high-water mark advances.
7. Sends a Wallet prepare with the old leader's real token and expects HTTP 409
   `urn:ledgermesh:wallet:stale-fencing-token`.
8. Reconnects the old leader (with its Compose DNS alias) and checks it stays a
   follower.

A cleanup trap reconnects the Wallet and the old leader if any step fails. The
test is separate from `make check` because it changes the local Compose network
and waits for lease expiry.

The script recreates the four containers on every run, so it does not reuse
one that an earlier run disconnected, and it makes every HTTP call from inside
the Compose network, so it does not depend on host ports.

Known limitations, found while running this test:

- A Coordinator that is disconnected and reconnected comes back with a new IP,
  so the database connections in its pool are dead. Without TCP keepalives or
  timeouts on those connections, a thread that reuses one blocks until the
  operating system gives up, which can take hours. In one run, the Coordinator
  kept its lease across a short disconnect, still reported `leader=1` and
  accepted new redemptions, but its 2PC recovery loop had stopped. Setting
  libpq keepalives and `tcp_user_timeout` on the Coordinator's engine would
  bound this.
- If the leader is cut off while it holds a per-transaction advisory lock in
  the Coordinator database, that session stays open until the database notices
  the dead peer, and the new leader cannot drive that transaction until then.
  Detaching the Wallet makes each attempt fail fast, so the lock is held only
  briefly in this test.
