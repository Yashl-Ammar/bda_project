# Reconciliation (MinHash/LSH merge of near-duplicate templates)

Code: `pipeline/reconcile.py` (used by every `*_rec` method in `scripts/run_parallel.py`).

## reconcile_tuning_2026-12-08.csv (threshold sweep; threshold frozen from it)

- **Command:** `python scripts/tune_reconcile.py Hadoop HealthApp OpenStack Mac BGL HDFS Spark Thunderbird`.
- **Code:** commit after `d2e9561` that adds `scripts/tune_reconcile.py`. Runs on the driver only, no LLM, no Spark; about 3 min in total.
- **Input:** the real-LLM serial LibreLog predictions (`runs/serial/serial-seed42/<System>/3_sorted.csv`). Scores are recomputed exactly from (true template, regex) pair counts, standard evaluator, norm variant.
- **Tuning datasets:** the 8 datasets *not* used in the real-LLM accuracy comparison. Apache, Zookeeper, Linux, Proxifier, OpenSSH and HPC are held out.
- **Grid:** off, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9 (compatibility threshold, also the MinHash/LSH candidate threshold).
- **Selection rule, written in the script before the sweep ran:** highest mean FGA over the tuning datasets; ties within 0.001 broken by fewer wrong merges, then the higher threshold. "Off" was a candidate.
- **Result: threshold 0.6**, frozen in `configs/default.yaml`.
- **`wrong_merges`** = merged components whose members' logs belong mostly to different true templates.

### Effect on serial LibreLog (threshold 0.6 vs off)

| Dataset | Templates | Wrong merges | GA | PA | FGA | FTA |
|---|---|---|---|---|---|---|
| Hadoop | 250 → 244 | 0 | 93.3 → 97.1 | 69.9 → 70.4 | 92.3 → 93.5 | 49.9 → 49.3 |
| HealthApp | 152 → 149 | 0 | 99.1 → 99.1 | 89.6 → 89.6 | 92.9 → 94.4 | 61.0 → 61.6 |
| OpenStack | 50 → 48 | 0 | 80.2 → 80.2 | 14.5 → 14.5 | 62.5 → 62.5 | 27.1 → 27.1 |
| Mac | 758 → 721 | 8 | 80.3 → 80.6 | 38.7 → 39.7 | 77.5 → 79.1 | 29.4 → 29.8 |
| BGL | 316 → 302 | 6 | 91.0 → 90.8 | 81.0 → 80.8 | 78.7 → 77.5 | 55.4 → 53.8 |
| HDFS | 46 → 44 | 0 | 82.4 → 100.0 | 85.4 → 96.8 | 87.0 → 93.3 | 58.7 → 62.2 |
| Spark | 263 → 250 | 3 | 88.4 → 88.6 | 79.9 → 79.9 | 81.5 → 85.0 | 41.0 → 42.1 |
| Thunderbird | 1,398 → 1,355 | 9 | 65.9 → 80.6 | 40.3 → 44.7 | 84.7 → 86.1 | 34.1 → 34.3 |
| **Mean** | | 26 | 85.1 → 89.6 | 62.4 → 64.5 | 82.1 → 83.9 | 44.6 → 45.0 |

- Reconciliation helps even the serial parser, because LibreLog itself sometimes answers one event with two templates (one with a variable kept as a constant).
- **HDFS:** two such pairs cover millions of logs, so GA rises from 82.4 to 100.
- **BGL** is the one dataset that gets slightly worse: its 6 wrong merges join different events.
- So `single_private_rec` (reconciliation on the serial reference) is the control. The parallel methods' gain from reconciliation must be compared with this gain on serial output.
