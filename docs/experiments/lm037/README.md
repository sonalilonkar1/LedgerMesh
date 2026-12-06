# LM-037 analysis deliverable

This directory contains the reproducible analysis generated from the committed LM-036 result set. It includes tables and SVG charts for throughput, latency, availability, recovery, contention, and blocking/compensation. The analysis compares only cells with matching machine-checkable workload metadata and at least three valid trials, keeps correctness and availability separate, and documents limitations instead of treating missing metrics as zero.

The CSV and JSON preserve each cell's users, run duration, think time, settle timeout, fault schedule, reset setting, application commit, excluded invalid trial IDs/reasons, and comparability flags. Invalid trials are never included in means, spreads, charts, or conclusions. Saga participant-fault conclusions are limited to the API fault targets used by LM-036; these runs do not test Saga-worker failure. Contention protocol comparisons are marked not comparable because the asynchronous Saga path creates a different offered load.

Generate it from the committed LM-036 evidence with:

```bash
LEDGERMESH_ENV=local uv run python -m tests.experiments.analyze_results \
  --results docs/experiments/lm036/results.json \
  --summary docs/experiments/lm036/summary.json \
  --manifest docs/experiments/lm036/manifest.json \
  --out docs/experiments/lm037
```

The raw run archive remains at the URL recorded in `docs/experiments/lm036/manifest.json`; raw Locust and fault files should not be committed into Git.
