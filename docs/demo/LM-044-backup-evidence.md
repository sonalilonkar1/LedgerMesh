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

## Member 3 fresh local runs (7 December 2026)

Re-run locally (Docker Compose, `LEDGERMESH_ENV=local`) so that each of Shirisha's scenarios has its own screenshots. These are local results, not staging.

| Scenario | Run ID/evidence | Result | Screenshots |
|---|---|---|---|
| Coordinator failover | `make etcd-minority-smoke` | Tokens 22 → 24; `ABORT_DECIDED` → `ABORTED` once; fresh `COMMITTED`; old token 409; passed | `member3-etcd-failover.png` |
| Duplicate delivery (`wallet.commands`) | `20261207T210313Z-saga-u5-f0445b` | Valid; 82 `COMPLETED`; copy consumed; one deduction; 0 violations | `member3-saga-duplicate-*.png` |
| Out-of-order delivery (`catalog.commands`) | `20261207T210628Z-saga-u5-916abe` | Valid; 82 `COMPLETED`; 2 copies replayed newest first and consumed; one reservation each; 0 violations | `member3-saga-reorder-*.png` |
| 2PC balance race | `20261207T210908Z-two_phase_commit-u20-e95e31` | Valid; 1 `COMMITTED`, 739 `ABORTED`; balance 150 → 50; 0 violations | `member3-2pc-race-*.png` |
| Saga balance race | `20261207T211349Z-saga-u20-0af597` | Valid; 1 `COMPLETED`, 3,160 `FAILED`, 0 `COMPENSATED`; balance 150 → 50; 0 violations | `member3-saga-race-*.png` |
| Invariants | live exporter, 13:36 PST, plus each run's `run.json` | `check_up 1.0`; every invariant `0.0`; all four runs 0 violations | `member3-invariants-*.png` |

**Excluded:** `20261207T211135Z-saga-u20-6cba63`, the first Saga race attempt.
- It was marked `RUN INVALID` because about 1,800 redemptions were still in progress when the default 30-second settle window ended (INV-07).
- They finished shortly afterwards (1 `COMPLETED`, the rest `FAILED`, balance 50).
- It was rerun with `--settle-timeout 3m` as `…0af597`.

`20261207T210143Z-saga-u5-7ca74c` is also not used. It was valid, but the duplicated command belonged to a redemption that had already failed for insufficient points, so it shows no business effect. It was rerun with `--think-time 2-3` as `…f0445b`.

The run folders are under `artifacts/load/` on Shirisha's laptop (not committed).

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
