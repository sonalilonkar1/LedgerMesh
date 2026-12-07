# LM-044 Final Demonstration Script

## Purpose

Demonstrate normal 2PC and Saga flows, duplicate and out-of-order delivery, contention, Coordinator failover, observability, and correctness. Use local infrastructure for fault injection. Use hosted staging only for its public health check until the hosted web route is confirmed.

## 0. Pre-demo checklist

Do not run infra-reset during the live demo: it deletes the transactions inspected later.

    git status --short
    git diff --check
    bash -n infra/scripts/etcd-minority-smoke.sh
    make infra-smoke
    export DEMO_ROOT="artifacts/demo/$(date -u +%Y%m%dT%H%M%SZ)"
    mkdir -p "$DEMO_ROOT"

## 1. Start the local stack

These targets are foreground processes. Use separate terminals.

Terminal 1:

    make infra-up
    make infra-smoke
    LEDGERMESH_ENV=local make db-seed
    uv run ledgermesh-topics

Terminal 2: make run-coordinator-saga

Terminal 3: make run-wallet-saga

Terminal 4: make run-catalog-saga

Terminal 5: make run-audit-consumer

Verify:

    curl -fsS http://localhost:8080
    curl -fsS http://localhost:8000/health
    curl -fsS http://localhost:8001/health
    curl -fsS http://localhost:8002/health
    curl -fsS http://localhost:8003/health

The local UI is http://localhost:8080.

## 2. Architecture explanation — Member 1

Explain that the Coordinator owns workflow state and leadership; Wallet owns points; Catalog owns inventory; Audit Ledger records immutable events; Kafka carries asynchronous commands/results; PostgreSQL stores durable state; etcd provides leadership and fencing; and Prometheus, Grafana, and Jaeger provide observability.

2PC keeps participants prepared until one durable commit/abort decision is known. Saga advances asynchronously and compensates completed steps when a later step fails.

## 3. Normal 2PC redemption — Member 2

    TWO_PC_RESPONSE="$(curl -fsS -X POST http://localhost:8000/v1/redemptions       -H 'Content-Type: application/json'       -H "Idempotency-Key: demo-2pc-$(date +%s)"       --data '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"two_phase_commit"}'       | tee "$DEMO_ROOT/2pc-create.json")"
    export TWO_PC_TX_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["transaction_id"])' <<<"$TWO_PC_RESPONSE")"
    echo "2PC transaction: $TWO_PC_TX_ID"

Poll and save transitions:

    for attempt in {1..30}; do
      curl -fsS "http://localhost:8000/v1/redemptions/$TWO_PC_TX_ID" | tee "$DEMO_ROOT/2pc-status-$attempt.json"
      state="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])' < "$DEMO_ROOT/2pc-status-$attempt.json")"
      case "$state" in COMMITTED|ABORTED) break;; esac
      sleep 1
    done
    curl -fsS "http://localhost:8000/internal/v1/redemptions/$TWO_PC_TX_ID/transitions" | tee "$DEMO_ROOT/2pc-transitions.json"

Expected: exactly one terminal outcome and no conflicting terminal transition.

## 4. Normal Saga redemption — Member 2

Use a new idempotency key:

    SAGA_RESPONSE="$(curl -fsS -X POST http://localhost:8000/v1/redemptions       -H 'Content-Type: application/json'       -H "Idempotency-Key: demo-saga-$(date +%s)"       --data '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"saga"}'       | tee "$DEMO_ROOT/saga-create.json")"
    export SAGA_TX_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["transaction_id"])' <<<"$SAGA_RESPONSE")"
    echo "Saga transaction: $SAGA_TX_ID"

Poll until terminal:

    for attempt in {1..60}; do
      curl -fsS "http://localhost:8000/v1/redemptions/$SAGA_TX_ID" | tee "$DEMO_ROOT/saga-status-$attempt.json"
      state="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])' < "$DEMO_ROOT/saga-status-$attempt.json")"
      case "$state" in COMPLETED|COMPENSATED|ABORTED|FAILED) break;; esac
      sleep 1
    done
    curl -fsS "http://localhost:8000/internal/v1/redemptions/$SAGA_TX_ID/transitions" | tee "$DEMO_ROOT/saga-transitions.json"

## 5. Duplicate and out-of-order delivery — Member 3

The harness resets databases by default. Run these scenarios before Sections 3–4, or use --no-reset intentionally.

Duplicate:

    RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-saga-duplicate"
    OUT_DIR="$DEMO_ROOT/$RUN_ID"; mkdir -p "$OUT_DIR"
    LEDGERMESH_ENV=local uv run python -m tests.load.run       --mode saga --users 5 --run-time 30s --settle-timeout 60s       --fault 'duplicate:wallet.results@10s+10s' --out "$OUT_DIR"       2>&1 | tee "$OUT_DIR/console.log"

Out-of-order:

    RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-saga-reorder"
    OUT_DIR="$DEMO_ROOT/$RUN_ID"; mkdir -p "$OUT_DIR"
    LEDGERMESH_ENV=local uv run python -m tests.load.run       --mode saga --users 5 --run-time 30s --settle-timeout 60s       --fault 'reorder:wallet.commands@10s+10s' --out "$OUT_DIR"       2>&1 | tee "$OUT_DIR/console.log"

Record the run ID, output directory, run.json, and console log.

## 6. Contention and race behavior — Member 3

balance-race is contention, not out-of-order delivery. Use 20 users and run both protocols:

    for mode in two_phase_commit saga; do
      RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$mode-balance-race"
      OUT_DIR="$DEMO_ROOT/$RUN_ID"; mkdir -p "$OUT_DIR"
      LEDGERMESH_ENV=local uv run python -m tests.load.run         --mode "$mode" --scenario balance-race --users 20         --run-time 30s --settle-timeout 60s --out "$OUT_DIR"         2>&1 | tee "$OUT_DIR/console.log"
    done

Low business success is expected when requests compete for one balance/resource. It is not a correctness failure if all requests settle and invariants remain zero.

## 7. Coordinator failover — Member 3

    make etcd-minority-smoke 2>&1 | tee "$DEMO_ROOT/etcd-minority-smoke.log"

Expected: the isolated Coordinator loses leadership, the follower becomes authoritative, stale requests are rejected, the in-flight transaction is recovered, and exactly one terminal outcome exists.

## 8. Correctness after every scenario

The exporter refreshes periodically. Require a fresh sample and zero violations:

    for attempt in {1..30}; do
      metrics="$(curl -fsS http://localhost:9105/metrics 2>/dev/null || true)"
      check_up="$(awk '$1 == "ledgermesh_invariant_check_up" {print $2; exit}' <<<"$metrics")"
      violations="$(awk '$1 == "ledgermesh_invariant_violations" {print $2; exit}' <<<"$metrics")"
      if [[ "$check_up" == "1.0" ]]; then break; fi
      sleep 1
    done
    test "$check_up" = "1.0"
    test "$violations" = "0.0"
    printf 'fresh invariant check: up=%s violations=%s\n' "$check_up" "$violations" | tee -a "$DEMO_ROOT/invariants.txt"

Also query each tracked transaction and its transitions. A successful load command alone is not sufficient.

## 9. Observability — Member 4

Open Grafana at http://localhost:3000, Prometheus at http://localhost:9090, and Jaeger at http://localhost:16686.

    curl -fsS http://localhost:8000/metrics > "$DEMO_ROOT/coordinator-metrics.txt"
    curl -fsS "http://localhost:8003/v1/transactions/$TWO_PC_TX_ID/events" > "$DEMO_ROOT/audit-events.json"

Save a Jaeger screenshot as $DEMO_ROOT/jaeger-redemption-trace.png. Do not include credentials or secrets.

## 10. Hosted staging check

Do not inject faults into staging:

    curl -fsS https://34-83-5-88.sslip.io/health

Expected response: {"status":"ok","service":"coordinator"}

If hosted / or /demo returns 404, state that the hosted UI is unavailable and continue with the local UI. Do not present the failed hosted route as a successful demo.

## Evidence index

| Demonstration | Evidence |
|---|---|
| Normal 2PC | 2pc-create.json, status, transitions |
| Normal Saga | saga-create.json, status, transitions |
| Duplicate delivery | scenario console.log, run.json |
| Out-of-order delivery | scenario console.log, run.json |
| 2PC/Saga contention | both race output directories |
| etcd failover | etcd-minority-smoke.log |
| Correctness | invariants.txt |
| Audit trail | audit-events.json |
| Distributed trace | jaeger-redemption-trace.png |
| Metrics | coordinator-metrics.txt, grafana-dashboard.png |

## Backup and cleanup

If a live fault demonstration fails, show the saved console log, run.json, invariant output, Jaeger trace, and Grafana screenshot. Stop foreground processes with Ctrl-C, save evidence, then run:

    docker compose -f infra/compose.yaml down
