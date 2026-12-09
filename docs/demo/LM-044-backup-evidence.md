# LM-044 Backup Evidence Index

This index records the successful final rehearsal runs and the evidence used to back up the public guest demonstration.

## Public demo

Primary hosted deployment:

```text
https://34-83-5-88.sslip.io
```


## Final evidence archive

[Download the final LM-044 rehearsal archive](https://drive.google.com/file/d/1_XN8TuMH0VQDnhHQ1BjwV6RJ6YDblFEu/view?usp=drive_link)

The archive contains saved transaction results, valid load-test runs, invariant checks, etcd failover output, and presentation screenshots.

## Valid retained runs

| Scenario | Protocol | Run ID/evidence | Result |
|---|---|---|---|
| Duplicate delivery | Saga | `20261207T170747Z-saga-u5-426987` | Valid; zero invariant violations |
| Out-of-order delivery | Saga | `20261207T171547Z-saga-u5-ae65ce` | Valid; zero invariant violations |
| Balance race | 2PC | `20261207T172357Z-two_phase_commit-u20-9f7eeb` | Valid retry; zero invariant violations |
| Balance race | Saga | `20261207T172904Z-saga-u20-8c8ba6` | Valid; zero invariant violations |
| Minority coordinator failover | 2PC/recovery | `etcd-minority-smoke.log` | Passed leadership, recovery, and fencing assertions |

## Excluded attempts and exact reasons

| Attempt | Failed check | Resolution |
|---|---|---|
| `20261207T165902Z-saga-duplicate` | Harness marked the run `RUN INVALID`; it was not used as the duplicate-delivery result | Re-run retained as `20261207T170747Z-saga-u5-426987` |
| `20261207T172116Z-2pc-balance-race` | Invariant check reported one violation and the harness marked the run invalid | Re-run retained as `20261207T172357Z-two_phase_commit-u20-9f7eeb` |

Only the retained valid runs are included in the zero-invariant-violation claim.

## Committed screenshot evidence

Screenshots are committed under:

```text
docs/demo/evidence/
```

| File | Evidence |
|---|---|
| `jaeger-2pc-recovery-trace.png` | Coordinator, Wallet, and Catalog distributed trace |
| `invariant-check.png` | Grafana invariant panel with checker running and zero violations |
| `etcd-failover.png` | Leader takeover, fencing, reconciliation, and recovery assertions |

### Failure lab on hosted staging (LM-058)

Captured from https://34-83-5-88.sslip.io/lab on December 9, 2026 after the five scenarios were run on staging with `tests/hosted/test_failure_lab.py` (12 passed). Every run passed with a fresh invariant check that started after the run and found 0 violations.

| File | Run id | Evidence |
|---|---|---|
| `lab-1-saga-duplicate.png` | `20261209T055418Z-saga-duplicate-028681` | Copied `wallet.commands` message discarded; points deducted exactly once |
| `lab-2-saga-out-of-order.png` | `20261209T055540Z-saga-reorder-c3d34e` | Older Catalog commands replayed late; no state moved backward |
| `lab-3-2pc-race.png` | `20261209T055649Z-2pc-race-f317ef` | 20 concurrent redemptions: 1 COMMITTED, 19 ABORTED, balance 1000 to 400 |
| `lab-4-saga-race.png` | `20261209T055751Z-saga-race-348e7f` | 20 concurrent redemptions: 1 COMPLETED, 19 FAILED, balance 1000 to 400 |
| `lab-5-coordinator-failover.png` | `20261209T055854Z-coordinator-failover-96fe6a` | Follower takes over with a larger fencing token; Wallet answers 409 to the old leader |
| `lab-jaeger-2pc-race-trace.png` | `20261209T061333Z-2pc-race-12b490` | Jaeger on staging (viewer login): the committed redemption traced across Coordinator, Catalog and Wallet, 64 spans |

## Rehearsal checklist

- [x] Public guest landing page opens.
- [x] Public guest Saga flow rehearsed.
- [x] Public guest 2PC flow rehearsed.
- [x] Duplicate delivery retained run verified.
- [x] Out-of-order delivery retained run verified.
- [x] 2PC race retained run verified.
- [x] Saga race retained run verified.
- [x] etcd failover and stale-fencing behavior verified.
- [x] Invariant results captured after the checks completed.
- [x] Jaeger trace evidence captured.
- [x] Grafana invariant evidence captured.
- [x] Local backup startup procedure documented.

The public guest UI is the live presentation path. Local artifacts and screenshots are backup evidence for failure and observability scenarios.
