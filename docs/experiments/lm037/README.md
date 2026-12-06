# LM-037 analysis deliverable

This directory contains the analysis of the committed LM-036 result set: [`analysis.md`](analysis.md) (table, charts, conclusions, recommendations and limitations), and the per-cell data in `analysis.csv` and `analysis.json`, including each cell's workload, excluded trials, correctness fields and comparability label.

The tables, charts and numbers are generated. The sentences around the numbers in the conclusions and recommendations are written for this result set in `tests/experiments/analyze_results.py`; re-read them if the results change.

Generate it from the committed LM-036 evidence with:

```bash
uv run python -m tests.experiments.analyze_results \
  --results docs/experiments/lm036/results.json \
  --summary docs/experiments/lm036/summary.json \
  --manifest docs/experiments/lm036/manifest.json \
  --out docs/experiments/lm037
```

The raw run archive remains at the URL recorded in `docs/experiments/lm036/manifest.json`; raw Locust and fault files should not be committed into Git.
