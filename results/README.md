# Results

Every result the report may use is stored here and committed to Git.
Bulky raw outputs (parsed logs, Parquet, full call logs) stay in `runs/`, which Git ignores.

## Layout

One folder per experiment or stage:

| Folder | Contents | Plan reference |
|---|---|---|
| `llm_server/` | LLM server latency and throughput | Stage 0, Step 2 |
| `diagnostics/` | D1/D2: templates spanning lengths, largest length bucket, speedup cap | Stage 0 checkpoint |
| `serial/` | Serial LibreLog baseline (small datasets, full HDFS, peak memory) | Stage 2 |
| `partitioning/` | Partition quality: template split rate, skew, caps (no LLM) | Stage 3 |
| `methods/` | Accuracy, LLM calls and consistency for each method × dataset | Stages 4–8 |
| `scaling/` | Speedup against worker count, with the predicted bound | Stage 8 |
| `figures/` | Plots for the report, made from the CSVs above | Stage 9 |

## Rules

- **Formats:** use CSV for tables, JSON for single-run summaries and PNG for figures. Keep files small (no raw logs).
- **Naming:** `<what>_<YYYY-MM-DD>.<ext>`, for example `d1_d2_2026-12-06.csv`. Never overwrite an earlier result; add a new dated file.
- **Provenance:** each folder has a `NOTES.md` listing, for every file:
  - the command that produced it
  - the commit hash of the code
  - the hardware
  - anything unusual (fallbacks, out-of-memory errors, reruns)
- **Fairness:** a result is only comparable with another if both used the same model, evaluator and frozen settings (`docs/PLAN.md` §5).
