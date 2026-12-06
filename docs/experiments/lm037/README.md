# LM-037 analysis deliverable

This directory contains the reproducible analysis generated from the committed LM-036 result set. The analysis compares identical configuration/mode cells, keeps correctness and availability separate, reports trial spread, and documents limitations instead of treating missing metrics as zero.

Generate it from the committed LM-036 evidence with:

```bash
LEDGERMESH_ENV=local uv run python -m tests.experiments.analyze_results \
  --results docs/experiments/lm036/results.json \
  --summary docs/experiments/lm036/summary.json \
  --manifest docs/experiments/lm036/manifest.json \
  --out docs/experiments/lm037
```

The raw run archive remains at the URL recorded in `docs/experiments/lm036/manifest.json`; raw Locust and fault files should not be committed into Git.
