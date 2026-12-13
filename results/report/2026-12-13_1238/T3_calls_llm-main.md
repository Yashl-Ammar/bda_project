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
