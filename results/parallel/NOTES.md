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

## parallel_llm-main.csv (real LLM, in progress)

- **Command:** `bash scripts/experiments.sh plans/llm-accuracy.txt` (detached, started 2026-12-08 12:08). Each line is `python scripts/run_parallel.py Apache Zookeeper Linux Proxifier OpenSSH HPC --methods ... --P 8 --cores 8 --driver-memory 3g --run llm-main`. Per-line logs are in `runs/experiments/`.
- **Code:** commit `ecde776`. WSL2, 12 GB RAM, RTX 3070, Llama-3-8B-Instruct NF4 on llm_server (`--workers 1`). Reconciliation threshold 0.6 (frozen, `results/reconcile/`).
- **Rows are appended as runs finish**, so this file is committed several times while the plan runs.
- **Line 1 (single_private, length_private, length_live and their `_rec`):** done for all 6 datasets.
  - length_private equals single_private exactly on all 6, in calls and in scores.
  - length_live equals them on Apache, Zookeeper, Linux and Proxifier. It saves calls on OpenSSH (39 vs 40 first calls) and on HPC (225 + 132 vs 259 + 162, i.e. −15% calls and 1.6× faster), with FGA 67.0 vs 64.6.
- **Seed sensitivity:** single_private (D1 per-group seeding) makes serial's exact calls, but some scores differ from serial (Linux GA 79.6 vs 93.6; Proxifier PA 48.0 vs 0.0). Only the sample drawn for a few large groups changed. Parallel methods are therefore compared with single_private, not with serial.
- **Line 2 (hash):** hash_private makes 3–7× the calls of single_private (Linux 1647 + 1336 vs 320 + 205). hash_live cuts that by about 2/3 on Apache and Zookeeper, and raises Zookeeper GA from 83.3 to 98.6.
