# LM-037: 2PC versus Saga trade-off analysis

> Preliminary: 5 users, 30s runs, 3 trials per cell, one machine. Not a capacity or latency benchmark.

## Evidence, terminology, and comparability

- Trials analyzed: **48**; valid trials used: **48**; excluded: **0**.
- **Correctness:** the invariant checker ran and found nothing, and every transaction reached a terminal state. A trial that could not be checked is `unverified`, never a pass. It is counted over all attempted trials.
- **Availability:** acceptance rate (accepted / attempted requests) and recovery times. **Business success** is successful / accepted, and is not correctness.
- Performance metrics use valid trials only.
- `comparable` needs at least 3 valid trials per protocol, the same workload, and a fault that hits both protocols the same way.
- `not_comparable_fault_target`: the fault removed a 2PC participant but only a Saga HTTP API; the Saga workers kept running.
- `not_comparable_offered_load`: contention scenarios, where the protocols received different request rates.
- `not_available`: the scenario exists for one protocol only.
- Raw artifacts: https://drive.google.com/file/d/1L1EZ7spfOB_ysR5w8it3k7xa4UvPhTAl/view?usp=sharing

## Comparison table

| Configuration | Mode | Protocol comparison | Attempted | Valid | Correctness | Unverified | Invariants | Non-terminal | Offered/s | Acceptance | Business success | Successes/s | Latency s | Settle s | Outage s | Healthy s | Blocking s | Retries | Compensations | Stock cap hit |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| balance-race | saga | not_comparable_offered_load | 3 | 3 | 1.000 | 0 | 0 | 0 | 84.966 | 0.999 | 0.000 | 0.011 | 33.760 | 62.392 | — | — | — | 0.000 | 0.000 | 3 |
| balance-race | two_phase_commit | not_comparable_offered_load | 3 | 3 | 1.000 | 0 | 0 | 0 | 21.401 | 0.998 | 0.002 | 0.028 | 0.887 | 5.337 | — | — | 0.044 | — | — | 3 |
| baseline | saga | comparable | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.255 | 1.000 | 1.000 | 3.140 | 0.760 | 1.113 | — | — | — | 0.000 | 0.000 | 1 |
| baseline | two_phase_commit | comparable | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.098 | 1.000 | 1.000 | 3.046 | 0.102 | 0.508 | — | — | 0.027 | — | — | 0 |
| catalog-stop | saga | not_comparable_fault_target | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.287 | 0.997 | 0.997 | 3.171 | 2.163 | 0.904 | 8.145 | 1.896 | — | 0.000 | 0.000 | 2 |
| catalog-stop | two_phase_commit | not_comparable_fault_target | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.124 | 1.000 | 0.732 | 2.252 | 2.035 | 0.488 | 8.346 | 2.066 | 0.034 | — | — | 0 |
| coordinator-kill | saga | not_comparable_fault_target | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.190 | 0.725 | 1.000 | 2.240 | 1.062 | 0.948 | 9.000 | 2.223 | — | 0.000 | 0.000 | 0 |
| coordinator-kill | two_phase_commit | not_comparable_fault_target | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.019 | 0.712 | 1.000 | 2.113 | 0.326 | 0.390 | 8.522 | 2.301 | 0.037 | — | — | 0 |
| duplicate-results | saga | not_available | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.352 | 1.000 | 0.984 | 3.223 | 0.820 | 0.700 | — | — | — | 0.000 | 0.000 | 3 |
| kafka-kill | saga | comparable | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.226 | 0.997 | 0.997 | 2.971 | 7.915 | 2.441 | 20.603 | 14.455 | — | 0.000 | 0.000 | 2 |
| kafka-kill | two_phase_commit | comparable | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.062 | 1.000 | 1.000 | 3.014 | 0.125 | 0.474 | 19.811 | 13.764 | 0.036 | — | — | 0 |
| last-unit-race | saga | not_comparable_offered_load | 3 | 3 | 1.000 | 0 | 0 | 0 | 64.338 | 0.998 | 0.001 | 0.010 | 37.885 | 68.459 | — | — | — | 0.000 | 73.333 | 3 |
| last-unit-race | two_phase_commit | not_comparable_offered_load | 3 | 3 | 1.000 | 0 | 0 | 0 | 19.415 | 0.999 | 0.002 | 0.028 | 2.815 | 4.931 | — | — | 0.050 | — | — | 3 |
| reorder-commands | saga | not_available | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.378 | 1.000 | 0.977 | 3.229 | 0.847 | 0.676 | — | — | — | 0.000 | 0.000 | 3 |
| wallet-pause | saga | not_comparable_fault_target | 3 | 3 | 1.000 | 0 | 0 | 0 | 3.408 | 0.994 | 0.974 | 3.201 | 0.828 | 0.919 | 5.588 | 0.003 | — | 0.000 | 0.000 | 3 |
| wallet-pause | two_phase_commit | not_comparable_fault_target | 3 | 3 | 1.000 | 0 | 0 | 0 | 2.740 | 1.000 | 0.940 | 2.538 | 0.367 | 0.436 | 5.538 | 0.010 | 0.028 | — | — | 0 |

## Charts

### Baseline throughput

![Baseline throughput](baseline-throughput.svg)

### Baseline latency

![Baseline latency](baseline-latency.svg)

### Availability by fault

![Availability by fault](availability-by-fault.svg)

### Recovery

![Recovery](recovery.svg)

### Recovery time to healthy

![Recovery time to healthy](recovery-time-to-healthy.svg)

### Contention offered load

![Contention offered load](contention-offered-load.svg)

### Contention drain

![Contention drain](contention-drain.svg)

### Blocking seconds

![Blocking seconds](blocking-seconds.svg)

### Compensation actions

![Compensation actions](compensation-actions.svg)

### Correctness

![Correctness](correctness.svg)

## Measured conclusions

All pairs are 2PC vs Saga.

- **Baseline:** latency 0.10 vs 0.76 s; successful throughput 3.05 vs 3.14 per second. Same throughput at this load, but a Saga redemption takes longer to reach its outcome.
- **Kafka outage:** latency 0.12 vs 7.92 s. 2PC does not use Kafka on its critical path; Saga waits for it to return.
- **Contention for the last unit:** Saga ran 73 compensations per trial (68–77) and needed 64–73 s to settle after the load stopped, against 4–6 s for 2PC.
- **2PC lock holding** averaged 0.027 s at baseline and 0.050 s in the last-unit race.

## Unexpected results

- **The same users offer very different load.** Saga answers with a fast `202`, so in the contention scenarios it received 21 vs 85 (balance) and 19 vs 64 (last unit) requests per second. Their latencies are not like for like.
- **Only Saga reached the seeded stock limit outside contention** (`Stock cap hit` column). Past that point requests are rejected, so throughput there measures the cap, and business success can read just under 1.00.
- **Balance race needed no compensation** (0), the last-unit race many. The wallet debit is the first Saga step, so losing on balance leaves nothing to undo.
- **2PC latency in the last-unit race varied widely** between trials (0.98–6.38 s). Three trials are too few to explain it.

## Recommendations

Which is better depends on what the caller needs. These conditions come from this system at this scale (5 to 20 users, one Docker host).

- **Prefer 2PC when the caller needs the outcome quickly:** baseline 0.10 vs 0.76 s, and 0.12 vs 7.92 s through a Kafka outage.
- **Prefer 2PC when undoing a step is costly,** for example with scarce inventory: it rejects losers at prepare, while Saga debits first and refunds (73 compensations per trial).
- **Saga fits when the caller can accept a `202` and a later outcome** and compensation is acceptable: it matched 2PC's baseline throughput (3.05 vs 3.14 successes/s) and holds no locks across services. These runs never made lock holding the bottleneck, so they do not show how much that is worth.
- **No recommendation for participant outages.** In `coordinator-kill`, `wallet-pause` and `catalog-stop`, 2PC lost the participant and Saga lost only its HTTP API.

## Exclusions and limitations

- Invalid trials are excluded from performance means, spreads and charts. Their IDs and reasons are preserved in analysis.json.
- A dash means not applicable or no observation, not zero.
- Five users (20 in contention), 30-second windows, one Docker host and three trials per cell do not establish production capacity.
- `retries` counts handler failures sent to the Saga retry topics. A Saga 0 is a measured value (no handler failed, even during faults); 2PC has no such path.
- Saga participant failures were not tested.

## Reproduction

```bash
uv run python -m tests.experiments.analyze_results \
  --results docs/experiments/lm036/results.json \
  --summary docs/experiments/lm036/summary.json \
  --manifest docs/experiments/lm036/manifest.json \
  --out docs/experiments/lm037
```
