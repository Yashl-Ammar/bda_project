### T6. Reconciliation (threshold 0.6) applied to serial LibreLog output

| Dataset | Templates | Wrong merges | GA | PA | FGA | FTA |
|---|---|---|---|---|---|---|
| Hadoop | 250 → 244 | 0 | 93.3 → 97.1 | 69.9 → 70.4 | 92.3 → 93.5 | 49.9 → 49.3 |
| HealthApp | 152 → 149 | 0 | 99.1 → 99.1 | 89.6 → 89.6 | 92.9 → 94.4 | 61.0 → 61.6 |
| OpenStack | 50 → 48 | 0 | 80.1 → 80.1 | 14.5 → 14.5 | 62.5 → 62.5 | 27.1 → 27.1 |
| Mac | 758 → 721 | 8 | 80.2 → 80.6 | 38.7 → 39.7 | 77.5 → 79.1 | 29.3 → 29.8 |
| BGL | 316 → 302 | 6 | 91.0 → 90.8 | 81.0 → 80.8 | 78.7 → 77.5 | 55.4 → 53.8 |
| HDFS | 46 → 44 | 0 | 82.3 → 100.0 | 85.3 → 96.7 | 87.0 → 93.3 | 58.7 → 62.2 |
| Spark | 263 → 250 | 3 | 88.4 → 88.6 | 79.8 → 79.9 | 81.5 → 84.9 | 41.0 → 42.1 |
| Thunderbird | 1398 → 1355 | 9 | 65.9 → 80.6 | 40.3 → 44.7 | 84.7 → 86.0 | 34.1 → 34.3 |

Tuning datasets only (the 6 accuracy datasets are held out). Source: results/reconcile/reconcile_tuning_2026-12-08.csv.
