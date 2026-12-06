# Scoring: scalable implementation of the standard Loghub-2.0 metrics

## Why

The standard evaluator (`~/lunar-repro/utils/evaluator_*.py`) works on per-line pandas DataFrames. On OpenSSH (0.64M lines) it took 700 s; on the 11–16M-line datasets it would be very slow and could run out of the 12 GB of RAM.

## What changed

GA, PA, FGA and FTA depend only on how many lines carry each pair (ground-truth template, predicted template). `pipeline/scoring.py` now:
1. counts the pairs, by streaming LibreLog's `3_sorted.csv` next to the ground truth (serial), or with a Spark `groupBy` on the predictions (parallel, `scripts/run_parallel.py: evaluate`);
2. normalizes each distinct template once;
3. computes the metrics from the counts (`metrics_from_pairs`), following the standard evaluator rule for rule.

Memory is proportional to the number of distinct pairs (thousands), not to the number of lines. The old per-line implementations are kept (`score`, `score_librelog_output_pandas`, `evaluate_pandas`) only for validation.

## scorer_validation_2026-12-06.csv

- Every metric (GA, PA, FGA, FTA, PTA, RTA, template counts; norm and raw variants; and the consistency metrics for parallel runs) is **identical** between the old and new implementations on all 5 serial datasets scored so far, and on all 6 Apache parallel test runs.
- Speed: OpenSSH 700 s → 2.5 s; the test process peaked at 0.55 GB.
- **Commit:** `c2542c8` plus this change. WSL2, 12 GB RAM.
- The serial queue started HDFS and later datasets with the new scorer, as each dataset runs in a fresh process. OpenSSH and HPC were scored with the old one; both give identical numbers.
