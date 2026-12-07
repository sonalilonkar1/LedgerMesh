# LM-044 final demonstration script

This is a four-person, evidence-producing demonstration. Member 1 presents
architecture and correctness; Member 2 operates normal 2PC and Saga flows;
Member 3 operates faults and recovery; Member 4 presents observability and
LM-037 results.

## 1. Prepare the local environment

```bash
set -Eeuo pipefail
make infra-up
make infra-smoke
LEDGERMESH_ENV=local make db-seed
uv run ledgermesh-topics
make run-coordinator-saga
make run-wallet-saga
make run-catalog-saga
make run-audit-consumer
RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-lm044"
OUT_DIR="$PWD/artifacts/lm044/$RUN_ID"
mkdir -p "$OUT_DIR"
make metrics-invariants >"$OUT_DIR/invariant-exporter.log" 2>&1 &
EXPORTER_PID=$!
cleanup() { kill "$EXPORTER_PID" 2>/dev/null || true; wait "$EXPORTER_PID" 2>/dev/null || true; }
trap cleanup EXIT INT TERM
curl --fail --silent --show-error http://localhost:9105/metrics >/dev/null
```

Open Grafana (`http://localhost:3000`), Prometheus (`http://localhost:9090`),
and Jaeger (`http://localhost:16686`).

## 2. Fail-closed correctness checks

```bash
check_invariants() {
  local scenario="$1" file="$OUT_DIR/invariants-$1.txt"
  curl --fail --silent --show-error http://localhost:9105/metrics | tee "$file" >/dev/null
  grep -q '^ledgermesh_invariant_violations' "$file" || {
    echo "No invariant metrics returned for $scenario" >&2; return 1;
  }
  awk '/^ledgermesh_invariant_violations/ && $NF != "0" && $NF != "0.0" { bad=1 }
       END { exit bad }' "$file" || {
    echo "Invariant violation detected for $scenario" >&2; return 1;
  }
}

save_transaction() {
  local tx_id="$1"
  curl --fail --silent --show-error "http://localhost:8000/v1/redemptions/$tx_id" \
    | tee "$OUT_DIR/$tx_id-status.json" >/dev/null
  curl --fail --silent --show-error \
    "http://localhost:8000/internal/v1/redemptions/$tx_id/transitions" \
    | tee "$OUT_DIR/$tx_id-transitions.json" >/dev/null
}
```

Each transaction must finish in `COMMITTED`, `ABORTED`, `COMPLETED`,
`COMPENSATED`, or `FAILED`; no transaction may remain in an in-progress state.
The history must contain one terminal outcome and no conflicting terminal
outcome.

## 3. Normal 2PC flow — Member 2

```bash
SCENARIO=normal-2pc
response="$(curl --fail --silent --show-error -X POST localhost:8000/v1/redemptions \
  -H "Idempotency-Key: $RUN_ID-2pc" -H 'Content-Type: application/json' \
  -d '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"two_phase_commit"}')"
echo "$response" | tee "$OUT_DIR/$SCENARIO-request.json"
TX_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["transaction_id"])' <<<"$response")"
python3 - "$TX_ID" <<'PY' | tee "$OUT_DIR/$SCENARIO-poll.jsonl"
import json, sys, time, urllib.request
tx_id=sys.argv[1]
for _ in range(30):
    with urllib.request.urlopen(f"http://localhost:8000/v1/redemptions/{tx_id}") as r: record=json.load(r)
    print(json.dumps(record), flush=True)
    if record["status"] in {"COMMITTED", "ABORTED"}: break
    time.sleep(1)
else: raise SystemExit(f"2PC transaction {tx_id} timed out")
PY
save_transaction "$TX_ID"
check_invariants "$SCENARIO"
```

Expected result: HTTP `202`, followed normally by `COMMITTED`.

## 4. Normal Saga flow — Member 2

Use the same command with a new idempotency key and Saga mode:

```bash
SCENARIO=normal-saga
response="$(curl --fail --silent --show-error -X POST localhost:8000/v1/redemptions \
  -H "Idempotency-Key: $RUN_ID-saga" -H 'Content-Type: application/json' \
  -d '{"user_id":"user-alice","reward_id":"reward-coffee","quantity":1,"coordination_mode":"saga"}')"
echo "$response" | tee "$OUT_DIR/$SCENARIO-request.json"
TX_ID="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["transaction_id"])' <<<"$response")"
python3 - "$TX_ID" <<'PY' | tee "$OUT_DIR/$SCENARIO-poll.jsonl"
import json, sys, time, urllib.request
tx_id=sys.argv[1]; terminal={"COMPLETED","COMPENSATED","FAILED","ABORTED"}
for _ in range(60):
    with urllib.request.urlopen(f"http://localhost:8000/v1/redemptions/{tx_id}") as r: record=json.load(r)
    print(json.dumps(record), flush=True)
    if record["status"] in terminal: break
    time.sleep(1)
else: raise SystemExit(f"Saga transaction {tx_id} timed out")
PY
save_transaction "$TX_ID"
check_invariants "$SCENARIO"
```

Expected result: `COMPLETED`, or an intentional compensation terminal state.

## 5. Duplicate and out-of-order delivery — Member 3

These are explicit LM-035 faults, not contention scenarios:

```bash
for SCENARIO_FAULT in \
  "duplicate-results|duplicate:wallet.results@10s+10s" \
  "reorder-commands|reorder:wallet.commands@10s+10s"; do
  SCENARIO="${SCENARIO_FAULT%%|*}"; FAULT="${SCENARIO_FAULT#*|}"
  mkdir -p "$OUT_DIR/$SCENARIO"
  uv run python tests/load/run.py --mode saga --users 5 --run-time 30s \
    --settle-timeout 60s --fault "$FAULT" --out "$OUT_DIR/$SCENARIO" \
    2>&1 | tee "$OUT_DIR/$SCENARIO/console.log"
  check_invariants "$SCENARIO"
done
```

The harness must exit successfully, all created transactions must settle, and
no duplicate business mutation or conflicting terminal outcome may occur.

## 6. Contention and race behavior — Member 3

```bash
for SCENARIO in balance-race last-unit-race; do
  mkdir -p "$OUT_DIR/$SCENARIO"
  uv run python tests/load/run.py --mode saga --scenario "$SCENARIO" --users 5 \
    --run-time 30s --settle-timeout 60s --out "$OUT_DIR/$SCENARIO" \
    2>&1 | tee "$OUT_DIR/$SCENARIO/console.log"
  check_invariants "$SCENARIO"
done
```

Contention may reject business requests, but all created transactions must
settle and invariants must remain zero.

## 7. Coordinator failover — Member 3

```bash
make etcd-minority-smoke 2>&1 | tee "$OUT_DIR/etcd-minority-smoke.log"
```

Expected: the old leader loses its lease, the follower takes over, the
in-flight transaction is recovered once, and the stale token is rejected.

## 8. Hosted guest flow — Member 2

Hosted URL: <https://34-83-5-88.sslip.io>. In a private browser window, select
**Try Demo**, redeem once with 2PC, then start a new guest session and repeat
with Saga. Failure scenarios are local-only.

```bash
LEDGERMESH_HOSTED_BASE_URL=https://34-83-5-88.sslip.io make hosted-smoke \
  2>&1 | tee "$OUT_DIR/hosted-smoke.log"
```

## 9. Observability and results — Member 4

Show the same transaction in structured logs, Prometheus/Grafana, Jaeger, and
the Audit Ledger using transaction and correlation IDs. Present
`docs/experiments/lm037/analysis.md`, separating correctness, acceptance,
business success, latency, recovery, blocking, and compensation.

If any invariant is non-zero, a run fails, or a transaction remains
non-terminal, preserve IDs and logs and switch to backup evidence. Do not reset
the environment first.

## 10. Presentation outline

1. Problem, architecture, ownership, and correctness — Member 1.
2. 2PC/Saga state transitions and normal processing — Member 2.
3. Duplicate, reorder, contention, and failover — Member 3.
4. Logs, metrics, traces, LM-037 results, limitations, and recommendation — Member 4.
