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

## parallel_llm-main.csv (real LLM, complete 2026-12-09)

- **Command:** `bash scripts/experiments.sh plans/llm-accuracy.txt` (detached, started 2026-12-08 12:08). Each line is `python scripts/run_parallel.py Apache Zookeeper Linux Proxifier OpenSSH HPC --methods ... --P 8 --cores 8 --driver-memory 3g --run llm-main`. Per-line logs are in `runs/experiments/`.
- **Code:** commit `ecde776`. WSL2, 12 GB RAM, RTX 3070, Llama-3-8B-Instruct NF4 on llm_server (`--workers 1`). Reconciliation threshold 0.6 (frozen, `results/reconcile/`).
- **Rows are appended as runs finish**, so this file is committed several times while the plan runs.
- **Line 1 (single_private, length_private, length_live and their `_rec`):** done for all 6 datasets.
  - length_private equals single_private exactly on all 6, in calls and in scores.
  - length_live equals them on Apache, Zookeeper, Linux and Proxifier. It saves calls on OpenSSH (39 vs 40 first calls) and on HPC (225 + 132 vs 259 + 162, i.e. −15% calls and 1.6× faster), with FGA 67.0 vs 64.6.
- **Seed sensitivity:** single_private (D1 per-group seeding) makes serial's exact calls, but some scores differ from serial (Linux GA 79.6 vs 93.6; Proxifier PA 48.0 vs 0.0). Only the sample drawn for a few large groups changed. Parallel methods are therefore compared with single_private, not with serial.
- **Line 2 (hash):** hash_private makes 3–7× the calls of single_private (Linux 1647 + 1336 vs 320 + 205). hash_live cuts that by about 2/3 on Apache and Zookeeper, and raises Zookeeper GA from 83.3 to 98.6.

## parallel_final.csv (final runs, real LLM, finished 2026-12-10 11:13)

- **What:** the two final systems on the 8 datasets that are not in the real-LLM accuracy set: `length_live_rec` (chosen by the pre-set rule in `STATUS.md`) and `lsh_live_rec` (the proposed full design, run as well by decision of the user, 2026-12-09). The 6 accuracy datasets use their `llm-main` rows (same code and settings).
- **Command:** `bash scripts/experiments.sh plans/final-run.txt` (one dataset per line). P = 8 partitions everywhere; partitions processed at once ("cores"): 8 for Hadoop, HealthApp, OpenStack, Mac; 2 for BGL and HDFS; 1 for Spark and Thunderbird. HDFS ran out of RAM with 8 and 4 cores (~1.7 GB per Python worker + 3.6 GB Spark JVM, 12 GB WSL), see `plans/memcheck-hdfs.txt` and `runs/experiments-memcheck.log`. Cores do not change results (same partitions), only time.
- **Code:** commits from `8f3ed97` (2026-12-09); from 16:14 with D8 (`fast_parse`, identical output, `DEVIATIONS.md`). Hadoop, HealthApp, OpenStack, BGL `length_live` and HDFS ran before D8.
- **Interruptions:** power cut 2026-12-09 ~17:13 to 22:47 (Mac `length_live` resumed from checkpoints, so its wall time is not clean); BGL `lsh_live` was stopped once at 16:14 (O(n²) stall, see D8) and rerun.
- **Wall time** is end to end for the base run (grouping + LLM + scoring) on one RTX 3070 shared by all partitions; `_rec` adds about 1-2 min. Serial times are from `results/serial/`.

| Dataset | Serial calls | Serial GA / FGA | Serial min | length_live calls | min | length_live_rec GA / FGA | lsh_live calls | min | lsh_live_rec GA / FGA |
|---|---|---|---|---|---|---|---|---|---|
| Hadoop | 230+153 | 93.3 / 92.3 | 14 | 230+147 | 15 | 94.9 / 92.3 | 238+163 | 16 | 91.8 / 91.7 |
| HealthApp | 123+59 | 99.1 / 92.9 | 38 | 123+57 | 6 | 99.1 / 94.4 | 129+64 | 4 | 86.2 / 93.8 |
| OpenStack | 2622+32 | 80.1 / 62.5 | 46 | 2622+35 | 31 | 80.1 / 62.5 | 566+36 | 11 | 37.6 / 60.0 |
| BGL | 304+178 | 91.0 / 78.7 | 22 | 303+180 | 14 | 91.0 / 78.2 | 304+183 | 15 | 91.0 / 78.2 |
| HDFS | 46+21 | 82.3 / 87.0 | 45 | 46+23 | 12 | 100.0 / 93.3 | 46+23 | 13 | 100.0 / 93.3 |
| Mac | 901+1135 | 80.2 / 77.5 | 222 | 902+1126 | 125 | 80.6 / 79.1 | 902+1126 | 210 | 80.6 / 79.1 |
| Spark | 227+157 | 88.4 / 81.5 | 79 | 226+151 | 53 | 88.6 / 85.1 | 230+152 | 55 | 88.5 / 84.5 |
| Thunderbird | 1284+705 | 65.9 / 84.7 | 186 | 1277+708 | 133 | 82.6 / 85.9 | 1289+715 | 136 | 82.7 / 85.8 |

- `length_live_rec` matches or beats serial LibreLog on GA and FGA on all 8 datasets except BGL FGA (−0.5), with the same LLM calls (±1%). Largest gains: HDFS GA 82.3 → 100.0, Thunderbird GA 65.9 → 82.6, Spark FGA 81.5 → 85.1.
- `lsh_live_rec` equals `length_live_rec` on the large datasets (BGL, HDFS, Mac, Spark, Thunderbird within 0.6 points) but loses GA on Hadoop (−3.1), HealthApp (−12.9) and OpenStack (−42.5): LSH cuts length buckets, the grouping tree then forms different groups (OpenStack: far fewer groups, 4.6× fewer calls, mixed events).
- Wall time: both systems are 1.0–6.6× faster than serial, but LSH is not faster than length partitioning where splitting should help (BGL, HDFS, Spark: 2–9% slower). With 1–2 partitions running at once (RAM) and one GPU, balance does not matter. Where LSH is faster (OpenStack, HealthApp) it made fewer LLM calls at an accuracy cost.

## parallel_oracle-main.csv, -r2, -r3 (oracle call counts, finished 2026-12-13 01:33)

- **What:** every configuration with the ground-truth stand-in LLM (`--oracle`, no GPU). It measures the LLM calls the design itself causes; accuracy is ~100% by construction, so only the call counts are used.
- **Command:** `bash scripts/experiments.sh plans/oracle-all.txt` (detached, started 2026-12-10 11:13). The plan's comments give the cores per line. P = 8 partitions except in the P sweep. Cores (partitions processed at once) do not change results: medium datasets 8, BGL 2, HDFS/Spark/Thunderbird 1 (RAM).
- **Coverage:**
  - Main table (P = 8): all configurations × 14 datasets, except `single_private(+rec)` on HDFS, Spark and Thunderbird (one worker holds the whole dataset: 9.5 GB RSS + swap on HDFS, killed) and `length_exact` on the 4 large datasets (same memory problem; skipped, user 2026-12-12). F1 in the report uses serial LibreLog's real-LLM first calls as the reference there.
  - P sweep (P = 2, 4, 12; 6 methods): complete for Apache, Zookeeper, Linux, Proxifier, OpenSSH, HPC and Hadoop. HealthApp is partial (`length_private` P2, P4) and is not used. Stopped 2026-12-12 11:30 (user): each run took ~90 min after the Ubuntu disk moved to an HDD.
  - Repeats r2, r3: the 4 `_live` methods × 10 small/medium datasets at P = 8.
- **Results:**
  - Summed over 14 datasets, first calls: `hash_private` 24,341 vs `hash_live` 10,868 (−55%); `length_private` 4,176 vs `length_live` 4,154 (−0.5%); `lsh_private` 4,299 vs `lsh_live` 4,181 (−2.7%).
  - `length_private` = `single_private` on all 11 datasets where both ran.
  - Mean first-call ratio to the serial reference (7 sweep datasets): `hash_private` 1.7× (P2), 3.1× (P4), 5.5× (P8), 7.5× (P12); `hash_live` 1.15× to 2.0×; length and LSH ≈ 1.0 at every P.
  - Repeats: 24 of 40 configurations identical across 3 runs; largest range 2 calls (2.5%).
- **Interruptions:**
  - WSL crashes 2026-12-10 17:43, 19:36, 20:43 and 2026-12-11 02:49, 11:13 (Windows out of memory, then C: full).
  - Fixes: `.wslconfig` memory=9GB with `autoMemoryReclaim=dropCache`; page file on C:; Ubuntu's ext4.vhdx moved to D: (HDD).
  - Every run resumed from partition checkpoints, so the counts are unaffected; wall times from these runs are not used.
- **Hardware:** WSL2 with 9 GB RAM (11–12 GB before 2026-12-11), 12 cores; no GPU used.
- **Tables:** T3, T8 and F1, F2 in `results/report/2026-12-13_1238/`.
