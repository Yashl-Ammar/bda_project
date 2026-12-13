### T2. Partition quality at P = 8 (ground truth, no LLM)

| Dataset | hash split % | hash extra pairs | hash balance | random_split split % | random_split extra pairs | random_split balance | length split % | length extra pairs | length balance | lsh split % | lsh extra pairs | lsh balance |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Apache | 93.1 | 182 | 7.83 | 41.4 | 32 | 6.50 | 0.0 | 0 | 1.98 | 6.9 | 4 | 6.66 |
| Zookeeper | 98.9 | 551 | 7.84 | 48.3 | 57 | 7.04 | 0.0 | 0 | 3.21 | 6.7 | 6 | 7.00 |
| Linux | 91.4 | 1425 | 7.83 | 12.1 | 93 | 7.62 | 0.9 | 3 | 2.12 | 1.8 | 12 | 7.63 |
| Proxifier | 100.0 | 75 | 7.78 | 63.6 | 11 | 6.62 | 9.1 | 1 | 2.08 | 54.5 | 8 | 6.62 |
| OpenSSH | 92.1 | 209 | 7.97 | 47.4 | 21 | 5.57 | 5.3 | 2 | 4.50 | 10.5 | 4 | 7.20 |
| HPC | 90.5 | 411 | 7.97 | 27.0 | 60 | 7.08 | 8.1 | 14 | 2.27 | 9.5 | 17 | 7.86 |
| Hadoop | 94.5 | 1356 | 7.92 | 25.4 | 82 | 7.57 | 0.9 | 2 | 2.67 | 3.8 | 15 | 7.98 |
| HealthApp | 94.9 | 749 | 7.92 | 64.7 | 166 | 7.05 | 1.9 | 3 | 2.19 | 26.9 | 45 | 7.66 |
| OpenStack | 100.0 | 314 | 7.93 | 27.1 | 31 | 6.39 | 0.0 | 0 | 1.99 | 6.2 | 9 | 7.79 |
| Mac | 84.5 | 2979 | 7.92 | 10.7 | 72 | 7.54 | 2.7 | 19 | 7.54 | 3.2 | 26 | 8.00 |
| BGL | 95.3 | 2016 | 7.99 | 25.0 | 119 | 7.92 | 3.1 | 12 | 2.67 | 3.8 | 16 | 7.94 |
| HDFS | 97.8 | 256 | 7.99 | 54.4 | 26 | 6.44 | 2.2 | 1 | 5.23 | 13.0 | 7 | 7.22 |
| Spark | 94.5 | 1452 | 8.00 | 19.9 | 74 | 6.39 | 2.5 | 9 | 3.96 | 6.8 | 17 | 7.48 |
| Thunderbird | 88.0 | 6337 | 8.00 | 33.8 | 448 | 7.12 | 2.4 | 46 | 4.67 | 3.5 | 64 | 8.00 |

split % = share of true templates whose logs land in more than one partition; extra pairs = Σ(partitions per template − 1), the extra first calls private caches can cost; balance = logs ÷ busiest partition (ideal 8). Source: results/partitioning/partition_quality_2026-12-08.csv.
