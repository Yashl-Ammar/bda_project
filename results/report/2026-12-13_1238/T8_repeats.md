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
