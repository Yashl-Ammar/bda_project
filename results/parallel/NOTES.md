# Stages 4-5: LibreLog on Spark partitions, private vs shared (Redis) caches

Code: `pipeline/parallel.py`, `scripts/run_parallel.py`. Changes to LibreLog: `DEVIATIONS.md`.

## validation_oracle_Apache_2026-12-06.csv

- **Command:** `python scripts/run_parallel.py Apache --methods single_private length_private length_live hash_private hash_live --P 4 --oracle --cores 4 --driver-memory 2g` (run name `test-oracle`, file renamed afterwards).
- **LLM:** the ground-truth stand-in (`OraclePipeline`), not the real model, to test the machinery without the GPU. With it, retries only happen when a group mixes several true events.
- **Code:** commit `99d45b9` plus the uncommitted Stage 4–5 files (the next commit). WSL2, 12 GB RAM, Spark `local[4]`. Serial LibreLog was running at the same time.

| Method (P = 4) | First + retry calls | Notes |
|---|---|---|
| single_private (serial) | 28 + 0 | Same 28 first calls as real serial LibreLog |
| length_private | 28 + 0 | Length partitions never split a group |
| length_live | 28 + 0 | 27 templates published, 41 pulled |
| hash_private | 105 + 1 | Each worker rediscovers templates: 3.75× serial |
| hash_live | 40 + 1 | Sharing removes most of them; 80 claim waits |

## validation_llm_Apache_2026-12-06.csv

- **Command:** `python scripts/run_parallel.py Apache --methods length_live --P 4 --cores 4 --driver-memory 2g` (run name `test-llm`), with the real model on the LLM server. Interrupted twice (after 45 s and 150 s) and resumed.
- **Result:** identical to serial LibreLog (`results/serial/`): 28 + 15 calls, standard GA/PA/FGA/FTA 100.0 / 74.9 / 100.0 / 58.6, 29 templates, no conflicts, no missing lines. Checkpoint/resume and the release of stale Redis claims work.
- The wall time (1,179 s) is meaningless: the calls queued behind the serial HPC run on the same GPU.
