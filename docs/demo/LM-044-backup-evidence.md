# LM-044 backup evidence package

Keep these artifacts outside Git when they are large; commit only stable
documentation and links.

## Required captures

- Healthy-stack screenshot showing `make infra-smoke` success.
- Normal 2PC terminal response and transition history.
- Normal Saga terminal response and transition history.
- Duplicate-delivery test output.
- Out-of-order/fault-harness run summary.
- Competing-redemption test output.
- `make etcd-minority-smoke` output.
- Grafana or Prometheus metrics view.
- Jaeger trace showing the redemption path.
- LM-037 analysis table and charts.

## Suggested recording names

```text
lm044-01-healthy-stack.png
lm044-02-2pc-happy-path.png
lm044-03-saga-happy-path.png
lm044-04-duplicate-and-reorder.txt
lm044-05-competing-redemptions.txt
lm044-06-etcd-failover.txt
lm044-07-observability.png
lm044-08-lm037-results.png
```

## Evidence index template

| ID | Scenario | Artifact | Expected result |
|---|---|---|---|
| E1 | Healthy stack | command output/screenshot | all required services healthy |
| E2 | 2PC happy path | transaction and trace | one `COMMITTED` outcome |
| E3 | Saga happy path | transaction and trace | one Saga terminal outcome |
| E4 | Duplicate/reorder | harness output | no conflicting terminal outcome |
| E5 | Competing race | focused tests | invariants remain zero |
| E6 | Failover | etcd smoke output | follower recovers and stale token is rejected |
| E7 | Observability | Grafana/Jaeger screenshots | IDs correlate across views |
| E8 | Comparison | LM-037 analysis | measured trade-offs and limitations |

Do not include credentials, cookies, agent keys, database passwords, or raw
auth tokens in screenshots, recordings, or committed artifacts.
