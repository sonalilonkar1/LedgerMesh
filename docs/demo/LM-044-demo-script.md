# LM-044 Final Demonstration Script

**Primary deployment:** https://34-83-5-88.sslip.io

**Duration:** 10–15 minutes. Localhost is backup-only.

## Handoffs

1. Member 1 (Shailen): business problem, public health check, and Saga request.
2. Member 2 (Sonali): Saga polling and normal 2PC comparison.
3. Member 3 (Shirisha): failure/recovery, duplicate/reorder, races, and invariants.
4. Member 4 (Deven): architecture, observability, security, trade-offs, and closing.

## Public opening — Member 1

Explain that LedgerMesh coordinates a reward redemption across independent wallet, catalog, and audit services while preserving consistency during duplicate requests, reordering, and failures.

```bash
export STAGING_URL="https://34-83-5-88.sslip.io"
curl -fsS "$STAGING_URL/health"
```

Expected response:

```json
{"status":"ok","service":"coordinator"}
```

## Public Saga flow — Member 1 to Member 2

```bash
SAGA_RESPONSE="$(curl -fsS -X POST "$STAGING_URL/v1/redemptions" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: professor-demo-$(date +%s)" \
  --data '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"saga"}')"
echo "$SAGA_RESPONSE"
SAGA_TX_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["transaction_id"])' <<<"$SAGA_RESPONSE")"
for attempt in {1..60}; do
  STATUS_JSON="$(curl -fsS "$STAGING_URL/v1/redemptions/$SAGA_TX_ID")"
  STATUS="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])' <<<"$STATUS_JSON")"
  echo "$STATUS_JSON"
  case "$STATUS" in COMPLETED|COMMITTED|ABORTED|FAILED|COMPENSATED|REJECTED) break;; esac
  sleep 1
done
```

Expected successful state: `COMPLETED`. Explain asynchronous steps and compensation.

## Public 2PC comparison — Member 2

Submit the same request with `"coordination_mode":"two_phase_commit"`, extract the returned transaction ID, and poll the same status endpoint. Expected state: `COMMITTED`.

Explain: `REQUESTED → PREPARING → COMMIT_DECIDED → COMMITTED`. 2PC provides an explicit all-participant decision but can hold prepared locks.

## Failure and recovery — Member 3

Show the saved etcd evidence: leader takeover, stale-fencing-token rejection, in-flight reconciliation, and successful post-recovery work. Inject a hosted fault live only if the exact operation has been rehearsed and is safe.

## Duplicate, reorder, and races — Member 3

Use the saved valid runs when public fault injection is unavailable:

| Scenario | Run ID |
|---|---|
| Saga duplicate | `20261207T170747Z-saga-u5-426987` |
| Saga reorder | `20261207T171547Z-saga-u5-ae65ce` |
| 2PC balance race | `20261207T172357Z-two_phase_commit-u20-9f7eeb` |
| Saga balance race | `20261207T172904Z-saga-u20-8c8ba6` |

Low business-success rates under exhausted balance/stock are expected; correctness is judged by invariants and terminal states.

## Observability and conclusion — Member 4

Show `docs/demo/evidence/invariant-check.png`, `jaeger-2pc-recovery-trace.png`, and `etcd-failover.png`. Explain correlation IDs, OpenTelemetry/Jaeger traces, Grafana metrics, invariant health, idempotency keys, and stale-token fencing.

Conclude: 2PC favors immediate all-or-nothing decisions; Saga favors asynchronous completion and compensation. The correct choice depends on consistency, availability, and latency requirements.

Use localhost only as backup if the hosted deployment becomes unavailable.
