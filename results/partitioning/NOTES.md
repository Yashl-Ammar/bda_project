# Stage 3: partition quality (ground truth only, no LLM)

Code: `pipeline/partitioning.py`, `scripts/partition_quality.py` (`make partition-quality`).

## partition_quality_dev_2026-12-06.csv (development run, provisional parameters)

- **Command:** `python scripts/partition_quality.py Apache Zookeeper --P 4 8` and `... OpenSSH HPC --P 4 8 12`, with `--driver-memory 2g` (serial LibreLog was running at the same time).
- **Code:** commit `43a5da7` plus the uncommitted Stage 3 files; the next commit adds them unchanged. Spark `local[6]`, WSL2 with 12 GB RAM.
- **Parameters:** the provisional ones in `configs/default.yaml` (salt_factor 1.0, lsh_num_perm 64, lsh_threshold 0.5, lsh_token_min_frac 1e-4). These are **not yet tuned**: the plan tunes them on a sample of a large dataset and then freezes them. Final results will be in a new file.
- **Datasets:** Apache, Zookeeper (P = 4, 8), OpenSSH, HPC (P = 4, 8, 12). The large datasets wait until serial LibreLog has freed the RAM.

### Columns

| Column | Meaning |
|---|---|
| `template_split_rate` | Share of ground-truth templates whose logs land in more than one partition |
| `split_template_log_share` | Share of logs that belong to such templates |
| `extra_template_part_pairs` | Sum over templates of (partitions holding it − 1). Estimates the extra first LLM calls that private caches cost over a shared cache |
| `balance_cap` | Total logs ÷ logs in the busiest partition: the speedup cap if time grows with log count |
| `skew` | Busiest partition ÷ ideal size |
| `length_bucket` (P = −1) | Every length bucket is its own partition with its own cache (no packing) |

### Check

The `length_bucket` rows reproduce the D1 diagnostic exactly: OpenSSH 22.04% and HPC 13.64% of logs belong to templates spanning several lengths (`results/diagnostics/`). This independently validates the Spark pipeline and the ground-truth join.

### First findings (8 workers)

| Dataset | Method | Templates split | Extra pairs | Balance cap |
|---|---|---|---|---|
| Zookeeper | hash | 98.9% | 551 | 7.84× |
| Zookeeper | length | 0% | 0 | 3.21× |
| Zookeeper | random_split | 48.3% | 57 | 7.04× |
| Zookeeper | lsh | 6.7% | 9 | 7.00× |
| HPC | hash | 90.5% | 411 | 7.97× |
| HPC | length | 8.1% | 14 | 2.27× |
| HPC | random_split | 27.0% | 60 | 7.08× |
| HPC | lsh | 9.5% | 23 | 7.86× |

- MinHash/LSH gets close to the balance of random splitting while keeping templates together almost as well as whole length buckets. This is the first half of the Stage 3 checkpoint in `docs/PLAN.md` §4.
- Packing several buckets per worker lowers private-cache waste. HPC has 55 extra pairs with one cache per bucket, but 14 with 8 packed workers.
- `balance_cap` counts logs only. The plan's second checkpoint condition (predicted gain over length partitioning by more than about 1.1× on a large dataset, using per-bucket grouping time) still needs the large datasets.

## lsh_tuning_2026-12-08.csv (LSH parameter sweep; parameters frozen from it)

- **Command:** `scripts/stage3_queue.sh` step `tune` = `python scripts/tune_lsh.py BGL HDFS --P 8 --out results/partitioning/lsh_tuning_2026-12-08.csv`.
- **Code:** commit `88ae079`. Spark `local[6]`, driver 4g, WSL2 with 12 GB RAM; nothing else running. 16 min.
- **Grid:** `lsh_threshold` ∈ {0.3, 0.5, 0.7, 0.9} × `lsh_token_min_frac` ∈ {1e-5, 1e-4, 1e-3, 1e-2}; `lsh_num_perm` 64 and `salt_factor` 1.0 fixed. One `random_split` row per dataset as the balance reference.
- **Tuning datasets:** BGL (4.6M logs) and HDFS (11.2M), the two large datasets whose serial runs fit comfortably in memory. Spark and Thunderbird are held out: they are only evaluated with the frozen parameters.
- **Selection rule, written in `scripts/tune_lsh.py` before the sweep ran:**
  1. keep configurations with skew ≤ 1.25 (busiest partition / ideal size) on every tuning dataset;
  2. pick the lowest total `extra_template_part_pairs` over the tuning datasets;
  3. ties: fewer distinct token sets, then the higher threshold.
- **Result: `lsh_threshold` 0.7, `lsh_token_min_frac` 0.01**, frozen in `configs/default.yaml` (commit `d2e9561`). 23 extra pairs over both datasets (next best 24 and 26), skew at most 1.11, 59 distinct token sets.

| Dataset (P = 8) | Method | Templates split | Extra pairs | Skew |
|---|---|---|---|---|
| BGL | random_split | 25.0% | 119 | 1.01 |
| BGL | lsh (frozen) | 3.8% | 16 | 1.01 |
| HDFS | random_split | 54.3% | 26 | 1.24 |
| HDFS | lsh (frozen) | 13.0% | 7 | 1.11 |

- **Interpretation:**
  - At the same balance, MinHash/LSH clustering of frequent-token sets splits 4–7× fewer templates than plain salting.
  - A high `lsh_token_min_frac` works best: keeping only very frequent tokens (in ≥ 1% of logs) leaves mostly the constant words of templates, so logs of one template collapse to one token set.
  - Every configuration met the skew limit, so the rule was decided by extra pairs alone.

## partition_quality_2026-12-08.csv (all 14 datasets, frozen parameters)

- **Command:** `scripts/stage3_queue.sh` step `quality` = `python scripts/partition_quality.py <all 14> --P 4 8 12`. HDFS, Spark and Thunderbird were finished by `runs/stage3_rest.sh` with `--driver-memory 3g`, while the real-LLM queue was running.
- **Parameters:** frozen LSH parameters (threshold 0.7, token frac 0.01, num_perm 64, salt_factor 1.0) in every row; see the `params` column.
- **Code:** `pipeline/partitioning.py` unchanged since commit 99d45b9.
  - The `commit` column differs between rows (d81722c, b007984, 565b71e) only because other files changed in between.
  - `-dirty` on Spark/Thunderbird is the fix in `scripts/partition_quality.py` that stopped caching the dataset: caching every log's token list overflowed the driver heap on 16M logs. The fix is committed with this file.
- **Hardware:** WSL2 with 12 GB RAM, Spark `local[6]`. `seconds` is not comparable between rows: the LLM queue was running at the same time.

### P = 8: share of templates split across partitions / extra template-partition pairs / balance cap (ideal 8)

| Dataset | hash | random_split | length | lsh |
|---|---|---|---|---|
| Apache | 93.1% / 182 / 7.83 | 41.4% / 32 / 6.51 | 0% / 0 / 1.98 | 6.9% / 4 / 6.66 |
| Zookeeper | 98.9% / 551 / 7.84 | 48.3% / 57 / 7.04 | 0% / 0 / 3.21 | 6.7% / 6 / 7.01 |
| Linux | 91.4% / 1,425 / 7.83 | 12.1% / 93 / 7.62 | 0.9% / 3 / 2.12 | 1.8% / 12 / 7.63 |
| Proxifier | 100% / 75 / 7.78 | 63.6% / 11 / 6.62 | 9.1% / 1 / 2.09 | 54.6% / 8 / 6.62 |
| OpenSSH | 92.1% / 209 / 7.97 | 47.4% / 21 / 5.57 | 5.3% / 2 / 4.51 | 10.5% / 4 / 7.20 |
| HPC | 90.5% / 411 / 7.97 | 27.0% / 60 / 7.08 | 8.1% / 14 / 2.28 | 9.5% / 17 / 7.86 |
| Hadoop | 94.5% / 1,356 / 7.92 | 25.4% / 82 / 7.57 | 0.8% / 2 / 2.67 | 3.8% / 15 / 7.98 |
| HealthApp | 94.9% / 749 / 7.93 | 64.7% / 166 / 7.05 | 1.9% / 3 / 2.19 | 26.9% / 45 / 7.66 |
| OpenStack | 100% / 314 / 7.93 | 27.1% / 31 / 6.39 | 0% / 0 / 1.99 | 6.2% / 9 / 7.79 |
| Mac | 84.5% / 2,979 / 7.92 | 10.7% / 72 / 7.55 | 2.7% / 19 / 7.55 | 3.2% / 26 / 8.00 |
| BGL | 95.3% / 2,016 / 7.99 | 25.0% / 119 / 7.93 | 3.1% / 12 / 2.67 | 3.8% / 16 / 7.94 |
| HDFS | 97.8% / 256 / 7.99 | 54.4% / 26 / 6.44 | 2.2% / 1 / 5.23 | 13.0% / 7 / 7.22 |
| Spark | 94.5% / 1,452 / 8.00 | 19.9% / 74 / 6.39 | 2.5% / 9 / 3.96 | 6.8% / 17 / 7.48 |
| Thunderbird | 88.0% / 6,337 / 8.00 | 33.8% / 448 / 7.12 | 2.4% / 46 / 4.67 | 3.6% / 64 / 8.00 |

- **Hash** (blind splitting) splits 85–100% of templates on every dataset: under private caches, almost every template is a potential duplicate LLM call.
- **Length** never cuts a LibreLog group. It splits only templates whose logs have several lengths (D1), but its balance is poor: 2.0–5.2× instead of 8× on 13 of 14 datasets (Mac: 7.5×), because one length bucket holds 20–50% of the logs (D2).
- **LSH** keeps balance close to hash (6.6–8.0×) while splitting few templates: ≤ 13% on 12 of 14 datasets, 1.4–9.5× fewer extra pairs than random splitting on all 14 (Thunderbird: 64 vs 448).
  - Exceptions: Proxifier (54.6%; 57 templates, and the largest bucket must be split) and HealthApp (26.9%).
- **Length-bucket reference rows (P = −1):** `split_template_log_share` equals the D1 diagnostic exactly on all 14 datasets (largest difference 3e-17).

## bucket_grouping_time_2026-12-08.csv (measured grouping time per length bucket)

- **Done:** 12 of 14 datasets.
- **Spark and Thunderbird are still to do:** grouping Spark's 4.1M-log bucket next to the real-LLM queue pushed available RAM to 0.36 GB, so the step was stopped. It resumes with `python scripts/bucket_grouping_time.py <datasets> --tag 2026-12-08` once the GPU queue is idle.
- The summed per-bucket times equal serial LibreLog's grouping time: Apache 3.1 vs 2.8 s, Hadoop 10.8 vs 9.3 s, BGL 252 vs 254 s, HDFS 737 vs 800 s.
