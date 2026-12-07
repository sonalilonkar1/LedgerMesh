# LM-044 Backup Evidence Index

This index records the successful final rehearsal runs for the LedgerMesh demonstration. Earlier invalid attempts were excluded from the final evidence archive.

## Final evidence archive

```text
/Users/sonalilonkar/Downloads/LM044-valid-rehearsal-20261207T181533Z.tgz
```

The archive contains the valid rehearsal evidence under:

```text
artifacts/demo/20261207T165849Z-rehearsal/
artifacts/demo/20261207T175146Z-normal/
```

## Successful scenarios

| Scenario | Mode | Run ID / evidence | Result |
|---|---|---|---|
| Duplicate delivery | Saga | `20261207T170747Z-saga-u5-426987` | Completed with zero invariant violations |
| Out-of-order delivery | Saga | `20261207T171547Z-saga-u5-ae65ce` | Completed with zero invariant violations |
| Balance race | 2PC | `20261207T172357Z-two_phase_commit-u20-9f7eeb` | Settled with zero invariant violations |
| Balance race | Saga | `20261207T172904Z-saga-u20-8c8ba6` | Settled with zero invariant violations |
| Minority Coordinator failover | 2PC/recovery | `etcd-minority-smoke.log` | Passed leadership, recovery, and fencing assertions |
| Normal redemption | 2PC | `ac277b65-3b99-4cce-a37a-935dbef0d9fb` | `COMMITTED` |
| Normal redemption | Saga | `9ba0fa98-5aab-4c53-b717-2f2b1577dfb0` | `COMPLETED` |

## Normal-flow evidence

Normal 2PC evidence:

```text
artifacts/demo/20261207T175146Z-normal/2pc-create.json
artifacts/demo/20261207T175146Z-normal/2pc-transaction-id.txt
artifacts/demo/20261207T175146Z-normal/2pc-final-status.json
artifacts/demo/20261207T175146Z-normal/2pc-transitions.json
artifacts/demo/20261207T175146Z-normal/invariant-metrics-after-2pc.txt
artifacts/demo/20261207T175146Z-normal/invariants-after-2pc.txt
```

2PC transition sequence:

```text
REQUESTED → PREPARING → COMMIT_DECIDED → COMMITTED
```

Normal Saga evidence:

```text
artifacts/demo/20261207T175146Z-normal/saga-create.json
artifacts/demo/20261207T175146Z-normal/saga-transaction-id.txt
artifacts/demo/20261207T175146Z-normal/saga-final-status.json
artifacts/demo/20261207T175146Z-normal/saga-transitions.json
artifacts/demo/20261207T175146Z-normal/invariant-metrics-after-saga.txt
artifacts/demo/20261207T175146Z-normal/invariants-after-saga.txt
```

Saga transition sequence:

```text
REQUESTED → DEDUCTING_POINTS → POINTS_DEDUCTED → RESERVING_INVENTORY → COMPLETED
```

Both normal flows reported:

```text
check_up=1.0 violations=0.0
```

## Fault and recovery evidence

```text
artifacts/demo/20261207T165849Z-rehearsal/etcd-minority-smoke.log
artifacts/demo/20261207T165849Z-rehearsal/invariants-after-saga-duplicate.txt
artifacts/demo/20261207T165849Z-rehearsal/invariants-after-reorder.txt
artifacts/demo/20261207T165849Z-rehearsal/invariants-after-2pc-race.txt
artifacts/demo/20261207T165849Z-rehearsal/invariants-after-saga-race.txt
artifacts/demo/20261207T165849Z-rehearsal/invariants-after-etcd.txt
```

The etcd log demonstrates leader loss, follower takeover, in-flight transaction reconciliation, new-leader success, and rejection of the old fencing token.

## Excluded attempts

These invalid attempts were removed from the final evidence directory:

```text
20261207T165902Z-saga-duplicate
20261207T172116Z-2pc-balance-race
```

They are not part of the valid archive because the harness reported `RUN INVALID` or invariant violations.

## Screenshot evidence

Add screenshots under:

```text
docs/demo/evidence/
```

Recommended filenames:

```text
jaeger-2pc-recovery-trace.png
invariant-check.png
etcd-failover.png
```

## Presentation note

These are preliminary local demonstrations, not capacity benchmarks. Present the normal 2PC and Saga transitions first, then fault/recovery logs, invariant results, and Grafana/Jaeger screenshots.
