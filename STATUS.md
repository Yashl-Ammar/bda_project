# Project status

**Last updated:** Tue 2026-12-08 22:45 · **Deadline:** Sun 2026-12-13 (night)

## In one sentence
We run the LibreLog log parser on several Spark workers at once and test whether
**sharing learned templates between workers (through Redis)** saves LLM calls
without hurting accuracy.

## Overall
| Part | Status |
|---|---|
| Building the system (all code) | ✅ done |
| Serial baseline, 14 datasets | ✅ done |
| Partitioning analysis, 14 datasets | ✅ done (grouping time: 12/14, Spark + Thunderbird left) |
| Experiments | ⏳ about one third done, see below |
| Report | ⬜ not started (tables/figures script `scripts/make_report.py` is ready) |

## Running right now
Real-LLM accuracy, hash methods: **Proxifier `hash_private`** (started 22:27).
Log: `runs/experiments-llm.log`. Runs by itself, resumes after any crash.

## Experiments: what has actually run
Numbers are datasets finished. `_rec` (reconciliation) comes free with its base run.

| Configuration | Oracle counts (14 datasets) | Real LLM (6 datasets) | Final run (14) | P sweep 2/4/12 (10) | Repeats ×3 (10) |
|---|---|---|---|---|---|
| single_private (+rec) | 0/14 | ✅ 6/6 | – | – | – |
| length_private (+rec) | 0/14 | ✅ 6/6 | – | 0/10 | – |
| length_live (+rec) | 0/14 | ✅ 6/6 | ❓ see decision | 0/10 | 0/10 |
| length_exact | 0/14 | 0/6 | – | – | – |
| hash_private (+rec) | 0/14 | ⏳ 3/6 | – | 0/10 | – |
| hash_live (+rec) | 0/14 | ⏳ 3/6 | – | 0/10 | 0/10 |
| random_split_live | 0/14 | 0/6 | – | – | 0/10 |
| lsh_private | 0/14 | 0/6 | – | 0/10 | – |
| lsh_live (+rec) | 0/14 | 0/6 | ❓ see decision | 0/10 | 0/10 |
| lsh_rounds | 0/14 | 0/6 | – | – | – |

Real-LLM datasets: Apache, Zookeeper, Linux, Proxifier, OpenSSH, HPC.
Results: `results/parallel/parallel_llm-main.csv` (notes in `results/parallel/NOTES.md`).

## Schedule
| When | Computer runs | People do |
|---|---|---|
| Tue night | finish hash methods (real LLM) | – |
| Wed | `lsh_live` on the 6 datasets (~3 h) → **pick the final system by the rule below** → memory check on HDFS → start the **final run** (14 datasets) | – |
| Thu | final run finishes; oracle call counts start | start writing the report |
| Fri | oracle counts; remaining real-LLM methods (LSH, rounds, exact) | write |
| Sat | everything stops by the evening; build tables and figures | write |
| Sun | – | finish, proofread, submit |

If we fall behind, we cut, in this order: oracle repeats and P sweep → `lsh_private` / `lsh_rounds` with the real LLM → `length_exact` with the real LLM.

## Decisions waiting
- [ ] **Final run configuration:** decided from the real-LLM results (user, 2026-12-08).
  `lsh_live` (+rec) runs next on the 6 datasets, right after hash (about Wed 09:00-12:00).
  **Rule, fixed before the results exist:** compare `lsh_live_rec` with `length_live_rec` on the 6 datasets.
  Choose `lsh_live_rec` (the plan's full design) if BOTH hold:
  1. mean GA and mean FGA are at most 1.0 point lower than `length_live_rec`;
  2. total LLM calls (first + retry) are at most 5% higher.
  Otherwise choose `length_live_rec`.
  Why this rule: on these small datasets LSH can't show its benefit (balancing very large length
  buckets), so the test is that it costs nothing; its benefit on large datasets comes from the
  partition-quality results (Stage 3).

## Key results so far
- Length-based splitting loses nothing: `length_private` = `single_private` on all 6 datasets.
- Sharing helps: HPC `length_live` 225+132 vs 259+162 calls (−15%), 1.6× faster.
- Sharing matters most when splitting is bad: hash on Zookeeper 413+220 → 134+142 calls, GA 83 → 99; Linux 1647+1336 → 791+899.
- LibreLog is sensitive to the random sample: compare with `single_private`, not with serial.

## Where things are
- Plan: `docs/PLAN.md` · Changes to LibreLog: `DEVIATIONS.md` · Results: `results/<experiment>/NOTES.md`
- Experiment queue: `scripts/experiments.sh plans/<plan>.txt` · Plans: `plans/`
