# Diagnostics D1/D2 (ground truth only, no LLM)

## d1_d2_2026-12-06.csv and length_hist_2026-12-06.csv

- **Command:** `python scripts/diagnostics_d1d2.py` (all 14 systems).
- **Code:** commit after `8cb3707` that adds `scripts/diagnostics_d1d2.py`. It uses the same definitions as `~/librelog-repro/scripts/diagnostics.py`, and LibreLog's preprocessing regexes are read from `~/librelog-repro/parser/evaluator.py`.
- **Data:** Loghub-2.0, Zenodo record 8275861. All 14 log files match LibreLog's Table II line counts (50,416,620 logs).
- **Hardware:** 12-core CPU, WSL2 with 12 GB RAM; 6 worker processes.
- **Run:** 94 s wall-clock, peak memory 0.8 GB.
- **Validation:** the 5 small datasets reproduce the reproduction's numbers exactly (`proposal_facts.md` §5).
- **Columns:**
  - D1 = `pct_logs_in_multi_len_templates`: share of logs whose true template spans more than one token length.
  - D2 = `largest_bucket_share` and `speedup_cap` = logs ÷ largest bucket.
  - `_pp` = after LibreLog's preprocessing; this is what its grouping tree keys on.
  - `amdahl_bound_a100` = Table II total time ÷ LLM time.
- **Row counts:** Apache, HPC and OpenSSH show one more row than the `.log` file's `wc -l`; the counts come from the structured CSV.

## speedup_model_2026-12-06.csv

A model, not a measurement. It uses LibreLog's Table II timings (A100) and assumes non-LLM work is proportional to the number of lines in each bucket.

- **Notation:** T = total time, L = LLM time, N = T − L, p = number of parallel workers. `length` sets p = min(length cap, 12); `split12` sets p = 12.
- **`_seq`** (LLM calls do not overlap with grouping work): speedup = T / (L + N/p).
- **`_ovl`** (LLM calls overlap fully with grouping work): speedup = T / max(L, N/p).
- **`gain`** = split12 ÷ length: the most that splitting large buckets (LSH plus salting) can add over length partitioning.
- **Caveats:**
  - Grouping time per bucket may not be proportional to line count; Drain's matching cost grows with the number of clusters.
  - Our GPU is 1.8–3.9× slower than an A100, which makes L larger and every gain smaller.
  - Measure per-bucket grouping time in Stage 3 to confirm.
