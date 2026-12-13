# Project status

**Last updated:** Sun 2026-12-13 12:45

## In one sentence
We run the LibreLog log parser on several Spark workers at once and test whether
**sharing learned templates between workers (through Redis)** saves LLM calls
without hurting accuracy.

## Overall
| Part | Status |
|---|---|
| Building the system (all code) | ✅ done |
| Serial baseline, 14 datasets | ✅ done |
| Partitioning analysis, 14 datasets | ✅ done (grouping time: 12/14, Spark + Thunderbird not run) |
| Experiments | ✅ **all finished** (Sun 01:33) |
| Report tables and figures | ✅ `results/report/2026-12-13_1238/` (T1–T6, T8, F1–F4) |
| Report text | ⏳ today |

## Experiments: what ran
| Configuration | Oracle counts (14) | Real LLM (6) | Final run (8 large/medium) | P sweep 2/4/12 | Repeats ×3 |
|---|---|---|---|---|---|
| single_private (+rec) | 11/14 (not HDFS, Spark, Thunderbird: ~10 GB per worker) | ✅ 6/6 | – | – | – |
| length_private (+rec) | ✅ 14/14 | ✅ 6/6 | – | 7/10 | – |
| length_live (+rec) | ✅ 14/14 | ✅ 6/6 | ✅ 8/8 (final system) | 7/10 | ✅ 10/10 |
| length_exact | 10/14 (not the 4 large) | ✅ 6/6 | – | – | – |
| hash_private (+rec) | ✅ 14/14 | ✅ 6/6 | – | 7/10 | – |
| hash_live (+rec) | ✅ 14/14 | ✅ 6/6 | – | 7/10 | ✅ 10/10 |
| random_split_live (+rec) | ✅ 14/14 | ✅ 6/6 | – | – | ✅ 10/10 |
| lsh_private | ✅ 14/14 | ✅ 6/6 | – | 7/10 | – |
| lsh_live (+rec) | ✅ 14/14 | ✅ 6/6 | ✅ 8/8 | 7/10 | ✅ 10/10 |
| lsh_rounds (+rec) | ✅ 14/14 | ✅ 6/6 | – | – | – |

The 6 real-LLM datasets are Apache, Zookeeper, Linux, Proxifier, OpenSSH and HPC. The final runs cover the other 8.

The P sweep is complete for 7 datasets: Apache, Zookeeper, Linux, Proxifier, OpenSSH, HPC and Hadoop. We stopped it on Sat because each HealthApp run took ~90 min on the HDD; the user approved.

Repeats cover the 10 small and medium datasets at P = 8.

Details: `results/parallel/NOTES.md`.

## Key results
- **Final system `length_live_rec`** (picked by the rule fixed in advance) matches or beats serial LibreLog on all 8 final datasets: HDFS GA 82→100, Thunderbird GA 66→83, Spark FGA 81.5→85.1.
- **Length partitioning loses nothing.** On the oracle, `length_private` = `single_private` on all 11 datasets where both ran.
- **Sharing matters most when the split is bad.** Oracle first calls summed over 14 datasets: `hash_private` 24,341 vs `hash_live` 10,868 (−55%). For length and LSH partitioning, sharing saves only 0.5–2.7%, because they already keep templates together.
- **Without sharing, waste grows with more workers.** `hash_private` uses 1.7× serial's first calls at P = 2 and 7.5× at P = 12. `hash_live` stays at 1.15–2.0× (F2).
- **Live sharing is stable.** Over 3 runs, 24 of 40 configurations were identical, and the largest range was 2 calls (2.5%) (T8).
- **LSH gives no wall-clock gain** on one GPU. `lsh_live_rec` loses GA on Hadoop, HealthApp and OpenStack.
- **LibreLog is seed-sensitive.** Compare against `single_private`, not serial (Linux: same calls, GA 93.6 vs 79.6).

## Decisions
- ✅ Final system: `length_live_rec`, by the rule. Preference noted: `lsh_live_rec`.
- [ ] **Headline metrics for the report:** plan default is LLM calls as the headline, plus template consistency (GA/FGA); wall time is secondary.

## Infrastructure incidents (for the limitations section)
- 3 power cuts and 5 WSL crashes. The crashes came from Windows running out of memory, then C: filling up.
- Fixes:
  - WSL memory capped at 9 GB with `autoMemoryReclaim`;
  - page file on C:;
  - Ubuntu's disk moved to D:.
- D: is an HDD, so I/O-heavy oracle runs became much slower after the move.
- Every job resumed from checkpoints. Nothing was rerun from scratch except damaged partitions.
- The auto-restart scheduled task and the helper scripts were removed on Sun 12:40.

## Where things are
- Plan: `docs/PLAN.md` · Changes to LibreLog: `DEVIATIONS.md` · Results: `results/<experiment>/NOTES.md`
- Report tables and figures: `python scripts/make_report.py` → `results/report/<timestamp>/`
- Experiment queue: `scripts/experiments.sh plans/<plan>.txt` · Plans: `plans/`
