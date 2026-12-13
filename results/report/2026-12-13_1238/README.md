# Report tables and figures (2026-12-13_1238)

Built by `python scripts/make_report.py` from the committed results in `results/`.

## Not yet available

- F1 (oracle-main): HDFS uses serial LibreLog's first calls (real LLM) as the reference, since single_private is missing there
- F1 (oracle-main): Spark uses serial LibreLog's first calls (real LLM) as the reference, since single_private is missing there
- F1 (oracle-main): Thunderbird uses serial LibreLog's first calls (real LLM) as the reference, since single_private is missing there
- F2 (oracle-main): averaged over 7 datasets with every P: Apache, HPC, Hadoop, Linux, OpenSSH, Proxifier, Zookeeper
- T7: grouping speedup model missing (bucket_grouping_time not finished)

## Tables

### T1. Serial LibreLog baseline (standard evaluator, norm variant)

| Dataset | Logs | Groups | LLM calls (first + retry) | GA | PA | FGA | FTA | Time (s) |
|---|---|---|---|---|---|---|---|---|
| Apache | 51,978 | 29 | 28 + 15 | 100.0 | 74.9 | 100.0 | 58.6 | 57 |
| Zookeeper | 74,273 | 77 | 56 + 30 | 99.4 | 80.8 | 90.4 | 67.5 | 100 |
| Linux | 23,921 | 441 | 320 + 205 | 93.6 | 21.1 | 77.1 | 35.1 | 939 |
| Proxifier | 21,320 | 57 | 47 + 110 | 69.2 | 0.0 | 28.6 | 4.1 | 1792 |
| OpenSSH | 638,947 | 40 | 40 + 30 | 42.8 | 24.7 | 70.1 | 36.4 | 150 |
| HPC | 429,988 | 321 | 259 + 157 | 84.4 | 96.1 | 64.6 | 53.3 | 4868 |
| Hadoop | 179,993 | 322 | 230 + 153 | 93.3 | 69.9 | 92.3 | 49.9 | 838 |
| HealthApp | 212,394 | 27996 | 123 + 59 | 99.1 | 89.6 | 92.9 | 61.0 | 2264 |
| OpenStack | 207,632 | 7221 | 2,622 + 32 | 80.1 | 14.5 | 62.5 | 27.1 | 2754 |
| Mac | 100,314 | 3926 | 901 + 1,135 | 80.2 | 38.7 | 77.5 | 29.3 | 13311 |
| BGL | 4,631,261 | 414 | 304 + 178 | 91.0 | 81.0 | 78.7 | 55.4 | 1317 |
| HDFS | 11,167,740 | 46 | 46 + 21 | 82.3 | 85.3 | 87.0 | 58.7 | 2719 |
| Spark | 16,075,117 | 258 | 227 + 157 | 88.4 | 79.8 | 81.5 | 41.0 | 4726 |
| Thunderbird | 16,601,745 | 8254 | 1,284 + 705 | 65.9 | 40.3 | 84.7 | 34.1 | 11137 |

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

### T3. LLM calls (first + retry) by method, P = 8 — oracle LLM

| Dataset | single_private | length_exact | length_private | length_live | hash_private | hash_live | random_split_live | lsh_private | lsh_rounds | lsh_live |
|---|---|---|---|---|---|---|---|---|---|---|
| Apache | 28 + 0 | 28 + 0 | 28 + 0 | 28 + 0 | 203 + 1 | 56 + 1 | 38 + 0 | 32 + 0 | 28 + 0 | 28 + 0 |
| Zookeeper | 56 + 1 | 56 + 1 | 56 + 1 | 56 + 1 | 413 + 8 | 83 + 6 | 58 + 2 | 59 + 1 | 57 + 1 | 56 + 1 |
| Linux | 321 + 16 | 321 + 16 | 321 + 16 | 321 + 16 | 1,645 + 67 | 572 + 51 | 344 + 16 | 326 + 16 | 326 + 16 | 326 + 16 |
| Proxifier | 57 + 0 | 57 + 0 | 57 + 0 | 56 + 0 | 158 + 0 | 125 + 0 | 70 + 0 | 73 + 0 | 73 + 0 | 69 + 0 |
| OpenSSH | 40 + 1 | 40 + 1 | 40 + 1 | 39 + 1 | 246 + 8 | 48 + 1 | 41 + 1 | 44 + 0 | 42 + 0 | 41 + 0 |
| HPC | 304 + 0 | 304 + 0 | 304 + 0 | 298 + 0 | 853 + 0 | 598 + 0 | 302 + 0 | 304 + 0 | 300 + 0 | 300 + 0 |
| Hadoop | 219 + 3 | 219 + 3 | 219 + 3 | 219 + 3 | 1,481 + 25 | 381 + 3 | 232 + 3 | 232 + 3 | 225 + 3 | 218 + 3 |
| HealthApp | 129 + 5 | 129 + 5 | 129 + 5 | 128 + 5 | 753 + 22 | 194 + 13 | 145 + 4 | 155 + 5 | 146 + 5 | 133 + 5 |
| OpenStack | 535 + 206 | 535 + 206 | 535 + 206 | 535 + 206 | 3,365 + 102 | 3,139 + 92 | 935 + 206 | 545 + 205 | 536 + 205 | 536 + 205 |
| Mac | 703 + 15 | 703 + 15 | 703 + 15 | 702 + 15 | 3,795 + 45 | 1,481 + 36 | 706 + 15 | 705 + 15 | 702 + 15 | 698 + 15 |
| BGL | 285 + 32 |  | 285 + 32 | 282 + 32 | 2,052 + 211 | 597 + 39 | 288 + 35 | 288 + 32 | 286 + 32 | 284 + 32 |
| HDFS |  |  | 46 + 1 | 45 + 1 | 308 + 2 | 99 + 0 | 45 + 1 | 53 + 1 | 52 + 1 | 47 + 1 |
| Spark |  |  | 227 + 4 | 225 + 4 | 1,512 + 32 | 549 + 11 | 230 + 6 | 237 + 4 | 233 + 4 | 224 + 4 |
| Thunderbird |  |  | 1,226 + 27 | 1,220 + 27 | 7,557 + 147 | 2,946 + 69 | 1,297 + 27 | 1,246 + 24 | 1,229 + 24 | 1,221 + 23 |

Source: results/parallel/parallel_oracle-main.csv.
### T3. LLM calls (first + retry) by method, P = 8 — real LLM

| Dataset | single_private | length_exact | length_private | length_live | hash_private | hash_live | random_split_live | lsh_private | lsh_rounds | lsh_live |
|---|---|---|---|---|---|---|---|---|---|---|
| Apache | 28 + 15 | 28 + 15 | 28 + 15 | 28 + 15 | 203 + 101 | 70 + 88 | 38 + 30 | 32 + 15 | 28 + 15 | 28 + 15 |
| Zookeeper | 56 + 30 | 56 + 30 | 56 + 30 | 56 + 30 | 413 + 220 | 134 + 142 | 62 + 45 | 59 + 32 | 57 + 32 | 57 + 32 |
| Linux | 320 + 205 | 320 + 205 | 320 + 205 | 320 + 205 | 1,647 + 1,336 | 791 + 899 | 378 + 259 | 325 + 205 | 325 + 205 | 325 + 205 |
| Proxifier | 47 + 112 | 47 + 112 | 47 + 112 | 47 + 112 | 151 + 336 | 109 + 263 | 57 + 136 | 63 + 146 | 59 + 137 | 54 + 130 |
| OpenSSH | 40 + 28 | 40 + 28 | 40 + 28 | 39 + 28 | 246 + 128 | 112 + 117 | 43 + 27 | 44 + 30 | 42 + 30 | 41 + 30 |
| HPC | 259 + 162 | 259 + 162 | 259 + 162 | 225 + 132 | 786 + 480 | 429 + 362 | 238 + 160 | 259 + 162 | 235 + 150 | 233 + 150 |

Source: results/parallel/parallel_llm-main.csv.

### T4. Accuracy with the real LLM (standard evaluator, norm variant), P = 8

| Dataset | Method | GA | PA | FGA | FTA | calls |
|---|---|---|---|---|---|---|
| Apache | length_private_rec | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | length_live_rec | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | random_split_live | 99.7 | 74.9 | 94.9 | 57.6 | 38 + 30 |
| Apache | random_split_live_rec | 100.0 | 74.9 | 100.0 | 58.6 | 38 + 30 |
| Apache | lsh_rounds | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | lsh_rounds_rec | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | lsh_live | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | lsh_live_rec | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | lsh_private | 59.9 | 64.8 | 94.9 | 57.6 | 32 + 15 |
| Apache | length_exact | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | hash_private | 92.5 | 69.3 | 67.6 | 50.0 | 203 + 101 |
| Apache | hash_live | 93.3 | 68.5 | 85.7 | 50.8 | 70 + 88 |
| Apache | hash_private_rec | 99.2 | 68.4 | 83.9 | 48.4 | 203 + 101 |
| Apache | hash_live_rec | 99.7 | 68.5 | 93.3 | 53.3 | 70 + 88 |
| Apache | single_private | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | length_private | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | length_live | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Apache | single_private_rec | 100.0 | 74.9 | 100.0 | 58.6 | 28 + 15 |
| Zookeeper | length_live | 99.4 | 80.8 | 90.4 | 67.5 | 56 + 30 |
| Zookeeper | single_private_rec | 99.3 | 80.8 | 89.7 | 66.7 | 56 + 30 |
| Zookeeper | length_private_rec | 99.3 | 80.8 | 89.7 | 66.7 | 56 + 30 |
| Zookeeper | length_live_rec | 99.3 | 80.8 | 89.7 | 66.7 | 56 + 30 |
| Zookeeper | random_split_live | 99.4 | 80.8 | 89.8 | 67.1 | 62 + 45 |
| Zookeeper | random_split_live_rec | 99.3 | 80.8 | 89.7 | 66.7 | 62 + 45 |
| Zookeeper | lsh_rounds | 99.4 | 80.8 | 90.4 | 67.5 | 57 + 32 |
| Zookeeper | lsh_rounds_rec | 99.3 | 80.8 | 89.7 | 66.7 | 57 + 32 |
| Zookeeper | hash_private | 83.3 | 73.6 | 63.5 | 63.5 | 413 + 220 |
| Zookeeper | hash_live | 98.6 | 80.9 | 80.9 | 68.2 | 134 + 142 |
| Zookeeper | hash_private_rec | 83.4 | 73.7 | 71.5 | 65.9 | 413 + 220 |
| Zookeeper | hash_live_rec | 98.5 | 80.8 | 80.2 | 67.4 | 134 + 142 |
| Zookeeper | lsh_live_rec | 99.3 | 80.8 | 89.7 | 66.7 | 57 + 32 |
| Zookeeper | lsh_live | 99.4 | 80.8 | 90.4 | 67.5 | 57 + 32 |
| Zookeeper | length_exact | 99.4 | 80.8 | 90.4 | 67.5 | 56 + 30 |
| Zookeeper | lsh_private | 99.4 | 80.8 | 90.4 | 67.5 | 59 + 32 |
| Zookeeper | length_private | 99.4 | 80.8 | 90.4 | 67.5 | 56 + 30 |
| Zookeeper | single_private | 99.4 | 80.8 | 90.4 | 67.5 | 56 + 30 |
| Linux | hash_private | 70.0 | 30.4 | 42.1 | 34.7 | 1647 + 1336 |
| Linux | hash_live | 73.6 | 30.3 | 56.0 | 32.7 | 791 + 899 |
| Linux | lsh_rounds_rec | 79.6 | 34.1 | 77.0 | 35.2 | 325 + 205 |
| Linux | lsh_rounds | 79.6 | 34.2 | 76.7 | 35.4 | 325 + 205 |
| Linux | random_split_live_rec | 77.0 | 33.5 | 73.1 | 35.0 | 378 + 259 |
| Linux | random_split_live | 76.8 | 33.5 | 71.6 | 35.2 | 378 + 259 |
| Linux | hash_private_rec | 73.6 | 32.7 | 50.0 | 34.9 | 1647 + 1336 |
| Linux | hash_live_rec | 73.8 | 32.0 | 58.3 | 33.3 | 791 + 899 |
| Linux | single_private | 79.6 | 31.9 | 76.7 | 35.4 | 320 + 205 |
| Linux | length_private | 79.6 | 31.9 | 76.7 | 35.4 | 320 + 205 |
| Linux | single_private_rec | 79.6 | 31.8 | 77.0 | 35.2 | 320 + 205 |
| Linux | length_live | 79.6 | 31.9 | 76.7 | 35.4 | 320 + 205 |
| Linux | length_exact | 79.6 | 31.9 | 76.7 | 35.4 | 320 + 205 |
| Linux | lsh_private | 79.6 | 34.2 | 76.7 | 35.4 | 325 + 205 |
| Linux | length_private_rec | 79.6 | 31.8 | 77.0 | 35.2 | 320 + 205 |
| Linux | length_live_rec | 79.6 | 31.8 | 77.0 | 35.2 | 320 + 205 |
| Linux | lsh_live_rec | 79.6 | 34.1 | 77.0 | 35.2 | 325 + 205 |
| Linux | lsh_live | 79.6 | 34.2 | 76.7 | 35.4 | 325 + 205 |
| Proxifier | length_exact | 69.2 | 48.0 | 28.0 | 8.0 | 47 + 112 |
| Proxifier | lsh_private | 3.1 | 24.2 | 16.4 | 6.6 | 63 + 146 |
| Proxifier | hash_live | 48.0 | 47.9 | 4.6 | 2.3 | 109 + 263 |
| Proxifier | hash_private | 0.0 | 42.1 | 0.0 | 2.0 | 151 + 336 |
| Proxifier | hash_live_rec | 49.5 | 48.8 | 11.3 | 5.6 | 109 + 263 |
| Proxifier | hash_private_rec | 1.5 | 43.0 | 5.2 | 5.2 | 151 + 336 |
| Proxifier | random_split_live | 51.0 | 47.9 | 17.2 | 3.4 | 57 + 136 |
| Proxifier | random_split_live_rec | 51.0 | 47.9 | 20.4 | 4.1 | 57 + 136 |
| Proxifier | lsh_rounds | 3.1 | 24.2 | 16.9 | 6.8 | 59 + 137 |
| Proxifier | lsh_rounds_rec | 3.1 | 24.2 | 20.4 | 8.2 | 59 + 137 |
| Proxifier | lsh_live_rec | 51.0 | 48.0 | 25.0 | 8.3 | 54 + 130 |
| Proxifier | lsh_live | 51.0 | 48.0 | 21.1 | 7.0 | 54 + 130 |
| Proxifier | single_private | 69.2 | 48.0 | 28.0 | 8.0 | 47 + 112 |
| Proxifier | length_private | 69.2 | 48.0 | 28.0 | 8.0 | 47 + 112 |
| Proxifier | length_live | 69.2 | 48.0 | 28.0 | 8.0 | 47 + 112 |
| Proxifier | single_private_rec | 69.2 | 48.0 | 30.4 | 8.7 | 47 + 112 |
| Proxifier | length_private_rec | 69.2 | 48.0 | 30.4 | 8.7 | 47 + 112 |
| Proxifier | length_live_rec | 69.2 | 48.0 | 30.4 | 8.7 | 47 + 112 |
| OpenSSH | lsh_private | 70.6 | 46.6 | 80.0 | 37.3 | 44 + 30 |
| OpenSSH | length_exact | 70.6 | 24.7 | 77.3 | 37.3 | 40 + 28 |
| OpenSSH | lsh_live_rec | 70.5 | 46.6 | 77.8 | 36.1 | 41 + 30 |
| OpenSSH | lsh_live | 70.6 | 46.6 | 80.0 | 37.3 | 41 + 30 |
| OpenSSH | hash_live_rec | 64.7 | 49.6 | 64.0 | 37.3 | 112 + 117 |
| OpenSSH | hash_private_rec | 67.5 | 48.8 | 61.3 | 37.3 | 246 + 128 |
| OpenSSH | hash_live | 58.9 | 49.6 | 58.2 | 38.0 | 112 + 117 |
| OpenSSH | hash_private | 39.7 | 40.6 | 50.6 | 36.1 | 246 + 128 |
| OpenSSH | lsh_rounds_rec | 70.5 | 46.6 | 77.8 | 36.1 | 42 + 30 |
| OpenSSH | lsh_rounds | 70.6 | 46.6 | 80.0 | 37.3 | 42 + 30 |
| OpenSSH | length_live_rec | 70.5 | 46.6 | 76.1 | 36.6 | 39 + 28 |
| OpenSSH | length_private_rec | 70.5 | 46.6 | 76.1 | 36.6 | 40 + 28 |
| OpenSSH | random_split_live_rec | 70.5 | 46.6 | 76.1 | 39.4 | 43 + 27 |
| OpenSSH | random_split_live | 70.6 | 46.6 | 77.3 | 40.0 | 43 + 27 |
| OpenSSH | length_private | 70.6 | 24.7 | 77.3 | 37.3 | 40 + 28 |
| OpenSSH | single_private | 70.6 | 24.7 | 77.3 | 37.3 | 40 + 28 |
| OpenSSH | single_private_rec | 70.5 | 46.6 | 76.1 | 36.6 | 40 + 28 |
| OpenSSH | length_live | 70.6 | 24.7 | 77.3 | 37.3 | 39 + 28 |
| HPC | hash_live | 84.3 | 96.9 | 52.6 | 46.0 | 429 + 362 |
| HPC | hash_private | 84.0 | 96.7 | 43.4 | 43.4 | 786 + 480 |
| HPC | hash_live_rec | 84.4 | 96.3 | 57.0 | 47.0 | 429 + 362 |
| HPC | hash_private_rec | 84.4 | 96.2 | 52.7 | 46.8 | 786 + 480 |
| HPC | single_private | 84.4 | 96.8 | 64.6 | 54.4 | 259 + 162 |
| HPC | length_private | 84.4 | 96.8 | 64.6 | 54.4 | 259 + 162 |
| HPC | length_live | 84.4 | 96.8 | 67.0 | 56.4 | 225 + 132 |
| HPC | single_private_rec | 84.4 | 96.9 | 69.9 | 57.9 | 259 + 162 |
| HPC | length_private_rec | 84.4 | 96.9 | 69.9 | 57.9 | 259 + 162 |
| HPC | length_live_rec | 84.4 | 96.9 | 71.9 | 59.6 | 225 + 132 |
| HPC | length_exact | 84.4 | 96.8 | 64.6 | 54.4 | 259 + 162 |
| HPC | lsh_private | 84.4 | 96.8 | 64.6 | 54.4 | 259 + 162 |
| HPC | lsh_live_rec | 84.4 | 96.9 | 71.5 | 59.2 | 233 + 150 |
| HPC | lsh_live | 84.4 | 96.6 | 66.0 | 55.5 | 233 + 150 |
| HPC | lsh_rounds_rec | 84.4 | 96.9 | 71.5 | 59.2 | 235 + 150 |
| HPC | lsh_rounds | 84.4 | 96.6 | 66.0 | 55.5 | 235 + 150 |
| HPC | random_split_live_rec | 84.4 | 97.1 | 70.3 | 59.3 | 238 + 160 |
| HPC | random_split_live | 84.3 | 96.8 | 63.6 | 55.4 | 238 + 160 |

Compare every method with single_private (same per-group seeding, D1). Source: results/parallel/parallel_llm-main.csv.

### T5. Template consistency — oracle LLM

| Dataset | Method | events | conflict events | across partitions | extra templates | templates found | true templates |
|---|---|---|---|---|---|---|---|
| Apache | length_live_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | lsh_private | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | lsh_live | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | lsh_rounds | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | hash_private_rec | 29 | 1 | 1 | 1 | 30 | 29 |
| Apache | length_private_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | single_private_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | random_split_live | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | hash_live_rec | 29 | 1 | 1 | 1 | 30 | 29 |
| Apache | length_exact | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | single_private | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | length_private | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | length_live | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | hash_private | 29 | 1 | 1 | 1 | 30 | 29 |
| Apache | hash_live | 29 | 1 | 1 | 1 | 30 | 29 |
| Apache | lsh_live_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Zookeeper | length_live | 89 | 0 | 0 | 0 | 79 | 89 |
| Zookeeper | length_exact | 89 | 0 | 0 | 0 | 79 | 89 |
| Zookeeper | single_private | 89 | 0 | 0 | 0 | 79 | 89 |
| Zookeeper | length_private | 89 | 0 | 0 | 0 | 79 | 89 |
| Zookeeper | hash_live | 89 | 10 | 10 | 27 | 89 | 89 |
| Zookeeper | hash_private | 89 | 12 | 12 | 69 | 88 | 89 |
| Zookeeper | random_split_live | 89 | 10 | 10 | 10 | 81 | 89 |
| Zookeeper | lsh_private | 89 | 0 | 0 | 0 | 79 | 89 |
| Zookeeper | lsh_live_rec | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | lsh_rounds | 89 | 0 | 0 | 0 | 79 | 89 |
| Zookeeper | lsh_live | 89 | 0 | 0 | 0 | 79 | 89 |
| Zookeeper | single_private_rec | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | length_private_rec | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | length_live_rec | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | hash_private_rec | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | hash_live_rec | 89 | 0 | 0 | 0 | 77 | 89 |
| Linux | lsh_live_rec | 338 | 4 | 0 | 50 | 385 | 338 |
| Linux | lsh_rounds | 338 | 4 | 0 | 53 | 390 | 338 |
| Linux | lsh_live | 338 | 4 | 0 | 53 | 390 | 338 |
| Linux | single_private_rec | 338 | 4 | 0 | 50 | 385 | 338 |
| Linux | length_private_rec | 338 | 4 | 1 | 50 | 385 | 338 |
| Linux | length_live_rec | 338 | 4 | 1 | 50 | 385 | 338 |
| Linux | hash_private_rec | 338 | 7 | 7 | 53 | 386 | 338 |
| Linux | hash_live_rec | 338 | 4 | 4 | 50 | 386 | 338 |
| Linux | lsh_private | 338 | 4 | 0 | 53 | 390 | 338 |
| Linux | length_exact | 338 | 4 | 1 | 53 | 390 | 338 |
| Linux | single_private | 338 | 4 | 0 | 53 | 390 | 338 |
| Linux | length_private | 338 | 4 | 1 | 53 | 390 | 338 |
| Linux | length_live | 338 | 4 | 1 | 53 | 390 | 338 |
| Linux | hash_private | 338 | 7 | 7 | 56 | 391 | 338 |
| Linux | hash_live | 338 | 4 | 4 | 53 | 391 | 338 |
| Linux | random_split_live | 338 | 4 | 0 | 53 | 390 | 338 |
| Proxifier | lsh_live_rec | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | random_split_live | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | hash_private | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | hash_live | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | length_live | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | length_private | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | single_private | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | length_exact | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | hash_live_rec | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | hash_private_rec | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | length_live_rec | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | length_private_rec | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | single_private_rec | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | lsh_live | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | lsh_rounds | 11 | 0 | 0 | 0 | 11 | 11 |
| Proxifier | lsh_private | 11 | 0 | 0 | 0 | 11 | 11 |
| OpenSSH | hash_live_rec | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | hash_private_rec | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | length_live_rec | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | length_private_rec | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | single_private_rec | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | lsh_live | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | lsh_rounds | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | lsh_private | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | random_split_live | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | hash_live | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | hash_private | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | length_live | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | length_private | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | single_private | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | length_exact | 38 | 0 | 0 | 0 | 38 | 38 |
| OpenSSH | lsh_live_rec | 38 | 0 | 0 | 0 | 38 | 38 |
| HPC | lsh_private | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | lsh_rounds | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | lsh_live | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | single_private_rec | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | length_live_rec | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | length_private_rec | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | hash_private_rec | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | hash_live_rec | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | lsh_live_rec | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | length_exact | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | length_private | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | single_private | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | hash_live | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | hash_private | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | random_split_live | 74 | 0 | 0 | 0 | 74 | 74 |
| HPC | length_live | 74 | 0 | 0 | 0 | 74 | 74 |
| Hadoop | hash_live_rec | 236 | 0 | 0 | 0 | 236 | 236 |
| Hadoop | lsh_private | 236 | 1 | 0 | 1 | 237 | 236 |
| Hadoop | lsh_rounds | 236 | 1 | 0 | 1 | 237 | 236 |
| Hadoop | lsh_live | 236 | 1 | 0 | 1 | 237 | 236 |
| Hadoop | single_private_rec | 236 | 0 | 0 | 0 | 236 | 236 |
| Hadoop | length_private_rec | 236 | 0 | 0 | 0 | 236 | 236 |
| Hadoop | length_live_rec | 236 | 0 | 0 | 0 | 236 | 236 |
| Hadoop | hash_private_rec | 236 | 0 | 0 | 0 | 236 | 236 |
| Hadoop | lsh_live_rec | 236 | 0 | 0 | 0 | 236 | 236 |
| Hadoop | length_private | 236 | 1 | 0 | 1 | 237 | 236 |
| Hadoop | length_exact | 236 | 1 | 0 | 1 | 237 | 236 |
| Hadoop | single_private | 236 | 1 | 0 | 1 | 237 | 236 |
| Hadoop | hash_private | 236 | 1 | 1 | 1 | 237 | 236 |
| Hadoop | length_live | 236 | 1 | 0 | 1 | 237 | 236 |
| Hadoop | hash_live | 236 | 1 | 1 | 1 | 237 | 236 |
| Hadoop | random_split_live | 236 | 1 | 1 | 1 | 237 | 236 |
| HealthApp | hash_live | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | hash_private | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | length_live | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | length_private | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | single_private | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | length_exact | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | lsh_live_rec | 156 | 0 | 0 | 0 | 155 | 156 |
| HealthApp | random_split_live | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | hash_private_rec | 156 | 0 | 0 | 0 | 155 | 156 |
| HealthApp | length_live_rec | 156 | 0 | 0 | 0 | 155 | 156 |
| HealthApp | length_private_rec | 156 | 0 | 0 | 0 | 155 | 156 |
| HealthApp | single_private_rec | 156 | 0 | 0 | 0 | 155 | 156 |
| HealthApp | lsh_live | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | lsh_rounds | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | lsh_private | 156 | 0 | 0 | 0 | 156 | 156 |
| HealthApp | hash_live_rec | 156 | 0 | 0 | 0 | 155 | 156 |
| OpenStack | lsh_private | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | lsh_rounds | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | lsh_live | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | single_private_rec | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | length_private_rec | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | length_live_rec | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | hash_private_rec | 48 | 4 | 4 | 6 | 48 | 48 |
| OpenStack | hash_live_rec | 48 | 0 | 0 | 0 | 48 | 48 |
| OpenStack | lsh_live_rec | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | length_exact | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | length_private | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | single_private | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | hash_private | 48 | 4 | 4 | 6 | 48 | 48 |
| OpenStack | hash_live | 48 | 0 | 0 | 0 | 48 | 48 |
| OpenStack | random_split_live | 48 | 2 | 0 | 2 | 48 | 48 |
| OpenStack | length_live | 48 | 2 | 0 | 2 | 48 | 48 |
| Mac | hash_live_rec | 626 | 0 | 0 | 0 | 622 | 626 |
| Mac | lsh_private | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | lsh_rounds | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | lsh_live | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | single_private_rec | 626 | 0 | 0 | 0 | 622 | 626 |
| Mac | length_private_rec | 626 | 0 | 0 | 0 | 622 | 626 |
| Mac | length_live_rec | 626 | 0 | 0 | 0 | 622 | 626 |
| Mac | hash_private_rec | 626 | 0 | 0 | 0 | 622 | 626 |
| Mac | lsh_live_rec | 626 | 0 | 0 | 0 | 622 | 626 |
| Mac | length_private | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | length_exact | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | single_private | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | hash_private | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | length_live | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | hash_live | 626 | 0 | 0 | 0 | 626 | 626 |
| Mac | random_split_live | 626 | 0 | 0 | 0 | 626 | 626 |
| BGL | random_split_live | 320 | 9 | 9 | 9 | 314 | 320 |
| BGL | hash_live | 320 | 11 | 11 | 13 | 320 | 320 |
| BGL | hash_private | 320 | 21 | 21 | 50 | 318 | 320 |
| BGL | length_live | 320 | 0 | 0 | 0 | 307 | 320 |
| BGL | length_private | 320 | 0 | 0 | 0 | 307 | 320 |
| BGL | single_private | 320 | 0 | 0 | 0 | 307 | 320 |
| BGL | lsh_live_rec | 320 | 0 | 0 | 0 | 299 | 320 |
| BGL | lsh_private | 320 | 0 | 0 | 0 | 307 | 320 |
| BGL | hash_live_rec | 320 | 7 | 7 | 9 | 308 | 320 |
| BGL | hash_private_rec | 320 | 11 | 11 | 28 | 306 | 320 |
| BGL | length_live_rec | 320 | 0 | 0 | 0 | 299 | 320 |
| BGL | length_private_rec | 320 | 0 | 0 | 0 | 299 | 320 |
| BGL | single_private_rec | 320 | 0 | 0 | 0 | 299 | 320 |
| BGL | lsh_live | 320 | 0 | 0 | 0 | 307 | 320 |
| BGL | lsh_rounds | 320 | 0 | 0 | 0 | 307 | 320 |
| HDFS | hash_live_rec | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | random_split_live | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | lsh_private | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | lsh_rounds | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | lsh_live | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | length_private_rec | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | hash_private_rec | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | length_live_rec | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | hash_live | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | length_private | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | hash_private | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | lsh_live_rec | 46 | 0 | 0 | 0 | 46 | 46 |
| HDFS | length_live | 46 | 0 | 0 | 0 | 46 | 46 |
| Spark | hash_private | 236 | 5 | 5 | 7 | 238 | 236 |
| Spark | hash_live | 236 | 3 | 3 | 4 | 238 | 236 |
| Spark | lsh_rounds | 236 | 2 | 1 | 2 | 236 | 236 |
| Spark | length_private | 236 | 2 | 1 | 2 | 236 | 236 |
| Spark | length_live | 236 | 2 | 1 | 2 | 236 | 236 |
| Spark | hash_live_rec | 236 | 2 | 2 | 3 | 235 | 236 |
| Spark | lsh_live_rec | 236 | 1 | 0 | 1 | 233 | 236 |
| Spark | length_private_rec | 236 | 1 | 0 | 1 | 233 | 236 |
| Spark | lsh_live | 236 | 2 | 1 | 2 | 236 | 236 |
| Spark | length_live_rec | 236 | 1 | 0 | 1 | 233 | 236 |
| Spark | hash_private_rec | 236 | 4 | 4 | 6 | 235 | 236 |
| Spark | random_split_live | 236 | 2 | 1 | 2 | 236 | 236 |
| Spark | lsh_private | 236 | 2 | 1 | 2 | 236 | 236 |
| Thunderbird | lsh_rounds | 1241 | 14 | 2 | 34 | 1273 | 1241 |
| Thunderbird | length_private_rec | 1241 | 14 | 2 | 32 | 1269 | 1241 |
| Thunderbird | hash_private | 1241 | 21 | 21 | 52 | 1286 | 1241 |
| Thunderbird | hash_live | 1241 | 16 | 16 | 44 | 1283 | 1241 |
| Thunderbird | length_private | 1241 | 14 | 2 | 34 | 1273 | 1241 |
| Thunderbird | length_live | 1241 | 14 | 2 | 34 | 1273 | 1241 |
| Thunderbird | lsh_private | 1241 | 14 | 2 | 34 | 1273 | 1241 |
| Thunderbird | random_split_live | 1241 | 15 | 6 | 36 | 1275 | 1241 |
| Thunderbird | lsh_live | 1241 | 14 | 2 | 34 | 1273 | 1241 |
| Thunderbird | length_live_rec | 1241 | 14 | 2 | 32 | 1269 | 1241 |
| Thunderbird | hash_live_rec | 1241 | 15 | 15 | 41 | 1278 | 1241 |
| Thunderbird | hash_private_rec | 1241 | 19 | 19 | 47 | 1279 | 1241 |
| Thunderbird | lsh_live_rec | 1241 | 14 | 2 | 32 | 1269 | 1241 |

conflict event = true event that received more than one template.
### T5. Template consistency — real LLM

| Dataset | Method | events | conflict events | across partitions | extra templates | templates found | true templates |
|---|---|---|---|---|---|---|---|
| Apache | length_private_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | length_live_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | random_split_live | 29 | 1 | 1 | 1 | 30 | 29 |
| Apache | random_split_live_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | lsh_rounds | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | lsh_rounds_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | lsh_live | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | lsh_live_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | lsh_private | 29 | 1 | 1 | 1 | 30 | 29 |
| Apache | length_exact | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | hash_private | 29 | 6 | 6 | 10 | 39 | 29 |
| Apache | hash_live | 29 | 2 | 2 | 5 | 34 | 29 |
| Apache | hash_private_rec | 29 | 3 | 3 | 4 | 33 | 29 |
| Apache | hash_live_rec | 29 | 1 | 1 | 2 | 31 | 29 |
| Apache | single_private | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | length_private | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | length_live | 29 | 0 | 0 | 0 | 29 | 29 |
| Apache | single_private_rec | 29 | 0 | 0 | 0 | 29 | 29 |
| Zookeeper | length_live | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | single_private_rec | 89 | 0 | 0 | 0 | 76 | 89 |
| Zookeeper | length_private_rec | 89 | 0 | 0 | 0 | 76 | 89 |
| Zookeeper | length_live_rec | 89 | 0 | 0 | 0 | 76 | 89 |
| Zookeeper | random_split_live | 89 | 12 | 12 | 12 | 78 | 89 |
| Zookeeper | random_split_live_rec | 89 | 0 | 0 | 0 | 76 | 89 |
| Zookeeper | lsh_rounds | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | lsh_rounds_rec | 89 | 0 | 0 | 0 | 76 | 89 |
| Zookeeper | hash_private | 89 | 28 | 28 | 56 | 100 | 89 |
| Zookeeper | hash_live | 89 | 6 | 6 | 7 | 84 | 89 |
| Zookeeper | hash_private_rec | 89 | 23 | 23 | 36 | 90 | 89 |
| Zookeeper | hash_live_rec | 89 | 6 | 6 | 7 | 83 | 89 |
| Zookeeper | lsh_live_rec | 89 | 0 | 0 | 0 | 76 | 89 |
| Zookeeper | lsh_live | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | length_exact | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | lsh_private | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | length_private | 89 | 0 | 0 | 0 | 77 | 89 |
| Zookeeper | single_private | 89 | 0 | 0 | 0 | 77 | 89 |
| Linux | hash_private | 338 | 139 | 139 | 270 | 503 | 338 |
| Linux | hash_live | 338 | 75 | 75 | 156 | 426 | 338 |
| Linux | lsh_rounds_rec | 338 | 17 | 4 | 77 | 366 | 338 |
| Linux | lsh_rounds | 338 | 18 | 5 | 79 | 369 | 338 |
| Linux | random_split_live_rec | 338 | 27 | 13 | 87 | 376 | 338 |
| Linux | random_split_live | 338 | 31 | 17 | 93 | 383 | 338 |
| Linux | hash_private_rec | 338 | 111 | 111 | 226 | 458 | 338 |
| Linux | hash_live_rec | 338 | 67 | 67 | 140 | 406 | 338 |
| Linux | single_private | 338 | 18 | 0 | 79 | 369 | 338 |
| Linux | length_private | 338 | 18 | 3 | 79 | 369 | 338 |
| Linux | single_private_rec | 338 | 17 | 0 | 77 | 366 | 338 |
| Linux | length_live | 338 | 18 | 3 | 79 | 369 | 338 |
| Linux | length_exact | 338 | 18 | 3 | 79 | 369 | 338 |
| Linux | lsh_private | 338 | 18 | 5 | 79 | 369 | 338 |
| Linux | length_private_rec | 338 | 17 | 2 | 77 | 366 | 338 |
| Linux | length_live_rec | 338 | 17 | 2 | 77 | 366 | 338 |
| Linux | lsh_live_rec | 338 | 17 | 4 | 77 | 366 | 338 |
| Linux | lsh_live | 338 | 18 | 5 | 79 | 369 | 338 |
| Proxifier | length_exact | 11 | 4 | 1 | 29 | 39 | 11 |
| Proxifier | lsh_private | 11 | 6 | 6 | 40 | 50 | 11 |
| Proxifier | hash_live | 11 | 9 | 9 | 66 | 76 | 11 |
| Proxifier | hash_private | 11 | 11 | 11 | 78 | 87 | 11 |
| Proxifier | hash_live_rec | 11 | 7 | 7 | 50 | 60 | 11 |
| Proxifier | hash_private_rec | 11 | 9 | 9 | 58 | 66 | 11 |
| Proxifier | random_split_live | 11 | 6 | 6 | 37 | 47 | 11 |
| Proxifier | random_split_live_rec | 11 | 6 | 6 | 28 | 38 | 11 |
| Proxifier | lsh_rounds | 11 | 6 | 6 | 38 | 48 | 11 |
| Proxifier | lsh_rounds_rec | 11 | 6 | 6 | 28 | 38 | 11 |
| Proxifier | lsh_live_rec | 11 | 5 | 5 | 27 | 37 | 11 |
| Proxifier | lsh_live | 11 | 5 | 5 | 36 | 46 | 11 |
| Proxifier | single_private | 11 | 4 | 0 | 29 | 39 | 11 |
| Proxifier | length_private | 11 | 4 | 1 | 29 | 39 | 11 |
| Proxifier | length_live | 11 | 4 | 1 | 29 | 39 | 11 |
| Proxifier | single_private_rec | 11 | 4 | 0 | 25 | 35 | 11 |
| Proxifier | length_private_rec | 11 | 4 | 1 | 25 | 35 | 11 |
| Proxifier | length_live_rec | 11 | 4 | 1 | 25 | 35 | 11 |
| OpenSSH | lsh_private | 38 | 2 | 2 | 3 | 37 | 38 |
| OpenSSH | length_exact | 38 | 2 | 2 | 4 | 37 | 38 |
| OpenSSH | lsh_live_rec | 38 | 2 | 2 | 2 | 34 | 38 |
| OpenSSH | lsh_live | 38 | 2 | 2 | 3 | 37 | 38 |
| OpenSSH | hash_live_rec | 38 | 6 | 6 | 7 | 37 | 38 |
| OpenSSH | hash_private_rec | 38 | 7 | 7 | 8 | 37 | 38 |
| OpenSSH | hash_live | 38 | 7 | 7 | 11 | 41 | 38 |
| OpenSSH | hash_private | 38 | 9 | 9 | 15 | 45 | 38 |
| OpenSSH | lsh_rounds_rec | 38 | 2 | 2 | 2 | 34 | 38 |
| OpenSSH | lsh_rounds | 38 | 2 | 2 | 3 | 37 | 38 |
| OpenSSH | length_live_rec | 38 | 2 | 2 | 2 | 33 | 38 |
| OpenSSH | length_private_rec | 38 | 2 | 2 | 2 | 33 | 38 |
| OpenSSH | random_split_live_rec | 38 | 2 | 2 | 2 | 33 | 38 |
| OpenSSH | random_split_live | 38 | 2 | 2 | 4 | 37 | 38 |
| OpenSSH | length_private | 38 | 2 | 2 | 4 | 37 | 38 |
| OpenSSH | single_private | 38 | 2 | 0 | 4 | 37 | 38 |
| OpenSSH | single_private_rec | 38 | 2 | 0 | 2 | 33 | 38 |
| OpenSSH | length_live | 38 | 2 | 2 | 4 | 37 | 38 |
| HPC | hash_live | 74 | 15 | 15 | 69 | 139 | 74 |
| HPC | hash_private | 74 | 23 | 23 | 95 | 161 | 74 |
| HPC | hash_live_rec | 74 | 14 | 14 | 56 | 126 | 74 |
| HPC | hash_private_rec | 74 | 20 | 20 | 65 | 131 | 74 |
| HPC | single_private | 74 | 5 | 0 | 50 | 121 | 74 |
| HPC | length_private | 74 | 5 | 5 | 50 | 121 | 74 |
| HPC | length_live | 74 | 5 | 5 | 43 | 114 | 74 |
| HPC | single_private_rec | 74 | 4 | 0 | 38 | 109 | 74 |
| HPC | length_private_rec | 74 | 4 | 4 | 38 | 109 | 74 |
| HPC | length_live_rec | 74 | 4 | 4 | 33 | 104 | 74 |
| HPC | length_exact | 74 | 5 | 5 | 50 | 121 | 74 |
| HPC | lsh_private | 74 | 5 | 5 | 50 | 121 | 74 |
| HPC | lsh_live_rec | 74 | 4 | 4 | 34 | 105 | 74 |
| HPC | lsh_live | 74 | 5 | 5 | 46 | 117 | 74 |
| HPC | lsh_rounds_rec | 74 | 4 | 4 | 34 | 105 | 74 |
| HPC | lsh_rounds | 74 | 5 | 5 | 46 | 117 | 74 |
| HPC | random_split_live_rec | 74 | 5 | 5 | 37 | 108 | 74 |
| HPC | random_split_live | 74 | 7 | 7 | 50 | 121 | 74 |

conflict event = true event that received more than one template.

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

### T8. Run-to-run stability of live sharing

| Dataset | Method | oracle-main | oracle-main-r2 | oracle-main-r3 | Range | Range % |
|---|---|---|---|---|---|---|
| Apache | length_live | 28 | 28 | 28 | 0 | 0.0 |
| Apache | hash_live | 56 | 56 | 56 | 0 | 0.0 |
| Apache | random_split_live | 38 | 38 | 38 | 0 | 0.0 |
| Apache | lsh_live | 28 | 28 | 28 | 0 | 0.0 |
| Zookeeper | length_live | 56 | 56 | 56 | 0 | 0.0 |
| Zookeeper | hash_live | 83 | 82 | 84 | 2 | 2.4 |
| Zookeeper | random_split_live | 58 | 58 | 58 | 0 | 0.0 |
| Zookeeper | lsh_live | 56 | 56 | 56 | 0 | 0.0 |
| Linux | length_live | 321 | 321 | 321 | 0 | 0.0 |
| Linux | hash_live | 572 | 573 | 573 | 1 | 0.2 |
| Linux | random_split_live | 344 | 344 | 344 | 0 | 0.0 |
| Linux | lsh_live | 326 | 326 | 326 | 0 | 0.0 |
| Proxifier | length_live | 56 | 57 | 57 | 1 | 1.8 |
| Proxifier | hash_live | 125 | 125 | 125 | 0 | 0.0 |
| Proxifier | random_split_live | 70 | 70 | 70 | 0 | 0.0 |
| Proxifier | lsh_live | 69 | 70 | 70 | 1 | 1.4 |
| OpenSSH | length_live | 39 | 39 | 39 | 0 | 0.0 |
| OpenSSH | hash_live | 48 | 49 | 49 | 1 | 2.1 |
| OpenSSH | random_split_live | 41 | 41 | 41 | 0 | 0.0 |
| OpenSSH | lsh_live | 41 | 40 | 40 | 1 | 2.5 |
| HPC | length_live | 298 | 299 | 299 | 1 | 0.3 |
| HPC | hash_live | 598 | 598 | 599 | 1 | 0.2 |
| HPC | random_split_live | 302 | 302 | 302 | 0 | 0.0 |
| HPC | lsh_live | 300 | 299 | 299 | 1 | 0.3 |
| Hadoop | length_live | 219 | 219 | 219 | 0 | 0.0 |
| Hadoop | hash_live | 381 | 380 | 380 | 1 | 0.3 |
| Hadoop | random_split_live | 232 | 233 | 233 | 1 | 0.4 |
| Hadoop | lsh_live | 218 | 218 | 218 | 0 | 0.0 |
| HealthApp | length_live | 128 | 128 | 128 | 0 | 0.0 |
| HealthApp | hash_live | 194 | 194 | 193 | 1 | 0.5 |
| HealthApp | random_split_live | 145 | 146 | 146 | 1 | 0.7 |
| HealthApp | lsh_live | 133 | 133 | 132 | 1 | 0.8 |
| OpenStack | length_live | 535 | 535 | 535 | 0 | 0.0 |
| OpenStack | hash_live | 3,139 | 3,140 | 3,139 | 1 | 0.0 |
| OpenStack | random_split_live | 935 | 935 | 935 | 0 | 0.0 |
| OpenStack | lsh_live | 536 | 536 | 536 | 0 | 0.0 |
| Mac | length_live | 702 | 702 | 702 | 0 | 0.0 |
| Mac | hash_live | 1,481 | 1,479 | 1,480 | 2 | 0.1 |
| Mac | random_split_live | 706 | 706 | 706 | 0 | 0.0 |
| Mac | lsh_live | 698 | 698 | 698 | 0 | 0.0 |

First LLM calls at P = 8, oracle LLM, 3 runs (oracle-main, oracle-main-r2, oracle-main-r3). 24 of 40 configurations identical in every run; largest range 2 calls (2.5%). Source: results/parallel/parallel_<run>.csv.

## Figures

![F1_call_ratio_llm-main.png](F1_call_ratio_llm-main.png)
![F1_call_ratio_oracle-main.png](F1_call_ratio_oracle-main.png)
![F2_calls_vs_P_oracle-main.png](F2_calls_vs_P_oracle-main.png)
![F3_template_split_rate.png](F3_template_split_rate.png)
![F4_reconcile_GA.png](F4_reconcile_GA.png)
