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

## Hosted failure scenario runs (LM-058)

Run on the staging site at `https://34-83-5-88.sslip.io/lab` on 2026-12-10 (times below in UTC, 2026-12-11), against the deployed stack. Each run used its own new guest wallet with 1,000 points. A run counts as passed only if every check held and a successful invariant check that **started after the run ended** found no violations.

| Scenario | Protocol | Run ID | Result | Invariant check |
|---|---|---|---|---|
| Duplicate delivery | Saga | `20261211T035149Z-saga-duplicate-73c8ec` | Passed: `wallet.deduct_points` at offset 22 replayed with the same event id (offset 23); `COMPLETED`; balance 1000 → 900, deducted once | started 03:51:54, run ended 03:51:51; 0 violations |
| Out-of-order delivery | Saga | `20261211T035403Z-saga-reorder-db3c48` | Passed: `catalog.reserve_inventory` offsets 21 and 20 replayed newest first; both `COMPLETED`; no state moved backward; balance 1000 → 800 | started 03:54:10, run ended 03:54:09; 0 violations |
| Balance race | 2PC | `20261211T035850Z-2pc-race-38d974` | Passed: 20 concurrent 600-point redemptions; 1 `COMMITTED`, 19 `ABORTED`; balance 1000 → 400; stock down by exactly 1 | started 03:59:01, run ended 03:58:58; 0 violations |
| Balance race | Saga | `20261211T035935Z-saga-race-4e58ec` | Passed: 20 concurrent 600-point redemptions; 1 `COMPLETED`, 19 `FAILED`; balance 1000 → 400; stock down by exactly 1 | started 03:59:53, run ended 03:59:40; 0 violations |
| Coordinator failover with fencing | 2PC | `20261211T040137Z-coordinator-failover-8a2d24` | Passed: `coordinator` (token 12) stepped down for 30 s; `coordinator-b` took over with token 14; Wallet answered `409` to token 12; in-flight and new redemptions both `COMMITTED` | started 04:01:56, run ended 04:01:41; 0 violations |

Screenshots of each run's result are in `docs/demo/evidence/lab-*.png` (below). Runs are kept on the staging page only until the next deploy; these screenshots and run IDs are the lasting record.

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
| `lab-saga-duplicate.png` | Staging lab: Saga duplicate delivery, passed with a fresh invariant check |
| `lab-saga-reorder.png` | Staging lab: Saga out-of-order delivery, passed with a fresh invariant check |
| `lab-2pc-race.png` | Staging lab: 2PC balance race, 1 `COMMITTED` and 19 `ABORTED` |
| `lab-saga-race.png` | Staging lab: Saga balance race, 1 `COMPLETED` and 19 `FAILED` |
| `lab-saga-race-transactions.png` | Staging lab: the Saga race's 20 transactions with their statuses and trace links |
| `lab-coordinator-failover.png` | Staging lab: Coordinator failover, new leader with a larger fencing token and the Wallet's `409` for the old one |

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
- [x] All five failure scenarios run and passed on hosted staging (`/lab`, LM-058), with fresh invariant checks.

The public guest UI is the live presentation path. Local artifacts and screenshots are backup evidence for failure and observability scenarios.
