# Project status

**Last updated:** Thu 2026-12-10 11:30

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
**Thu 11:13: FINAL RUNS COMPLETE** (8 datasets × `length_live_rec` and `lsh_live_rec`; table and notes in
`results/parallel/NOTES.md`). `length_live_rec` matches or beats serial LibreLog on all 8 (HDFS GA 82→100,
Thunderbird GA 66→83). LLM server stopped (oracle needs no GPU).
**Oracle call counts running** since 11:13 (`plans/oracle-all.txt`, log `runs/experiments-oracle.log`).

**Thu 07:05:** final runs done for 7 of 8 datasets (Hadoop, HealthApp, OpenStack, BGL, HDFS, Mac, Spark);
**Thunderbird** running (1 worker at a time, ~3-5 h). The **oracle call counts start automatically**
afterwards (`plans/oracle-all.txt`, log `runs/experiments-oracle.log`): all configurations on the 10
small/medium datasets, then the 4 large ones, then the P sweep, repeats, and length_exact on large data.

**Wed 23:00:** second power cut (~17:13 to 22:47) cost ~5.5 h; final runs restarted from checkpoints.
Final runs now cover the **8 datasets not in the real-LLM column**; the 6 accuracy datasets reuse
their `llm-main` results (same code and settings; user 2026-12-09). Done: Hadoop, HealthApp,
OpenStack, HDFS (both systems), BGL (`length_live`). Left: Mac, Spark, Thunderbird, BGL `lsh_live`
(~15-18 h, about Thu afternoon). Then oracle call counts.
D8 (16:14): equivalent linear-time `parse` (LibreLog's memory-hit loop is O(n²) and stalled BGL `lsh_live`).

**Final runs started 13:39** (`plans/final-run.txt`, log `runs/experiments-final.log`): `length_live(_rec)` and `lsh_live(_rec)` on all 14.
Memory: HDFS ran out of RAM with 8 and 4 workers at once (~1.7 GB per worker + 3.6 GB Spark JVM), so BGL/HDFS run 2 at a time and Spark/Thunderbird 1 at a time (still P = 8 partitions, same results). Oracle HDFS at 2 cores: 9 min per run.
**Real-LLM column complete (13:23):** all 10 configurations on all 6 datasets. `length_exact` = `single_private` exactly on all 6 (correctness check passed). Power cut 10:42-11:12 cost ~35 min; everything resumed from checkpoints.

**Chain (all automatic, Wed 2026-12-09):** real-LLM line 5 (OpenSSH, HPC) → HDFS memory check (oracle) →
**final runs** start by themselves (`runs/start_final_when_ready.sh`): `length_live_rec` and `lsh_live_rec`
on all 14 datasets, 8 cores if the check left ≥ 2 GB RAM free, else 4 cores. Log: `runs/experiments-final.log`.

### Before (Tue)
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
| Wed | real LLM: `lsh_live`, then `random_split_live` and `lsh_rounds` (all with `_rec`) | – |
| Thu morning | **look at all candidates, pick the final system by the rule below**; memory check on HDFS; start the **final run** (14 datasets, ~15 h) | start writing the report |
| Fri | final run finishes; oracle call counts | write |
| Sat | everything stops by the evening; build tables and figures | write |
| Sun | – | finish, proofread, submit |

If we fall behind, we cut, in this order: `lsh_private` and `length_exact` with the real LLM (they have oracle counts) → oracle repeats and P sweep → hash on HPC with the real LLM.

## Decisions waiting
- [ ] **Final run configuration:** chosen only after ALL sharing candidates have real-LLM results
  on the 6 datasets (user, 2026-12-08). Expected around Thu morning.
  **Candidates:** `length_live_rec`, `lsh_live_rec`, `random_split_live_rec`, `lsh_rounds_rec`
  (methods without sharing can't be the final system; `length_exact` is serial's exact behaviour).
  **Rule, fixed before the results exist:**
  1. Keep the candidates whose mean GA and mean FGA over the 6 datasets are within 1.0 point of the best candidate.
  2. Of those, choose the one with the fewest total LLM calls (first + retry).
  3. If several are within 5% of the fewest calls, prefer the plan's full design `lsh_live_rec`,
     then `length_live_rec` (simplest), then the others.
  Preference (not a decision): `lsh_live_rec` is the system we proposed, so we hope it qualifies.
  The rule above stays as written either way.

- [ ] **Headline metrics for the report** (LLM calls vs wall time vs accuracy/consistency): to settle
  after the real-LLM results are in (user, 2026-12-08). Plan default: LLM calls headline, time secondary.
- [ ] To check: group-level comparison of serial vs `length_live` on HPC (which groups skipped the LLM thanks to shared templates).

### Candidate results (real LLM, 6 datasets, finished Wed 08:52)
| Candidate | mean GA | mean FGA | total calls | conflicts |
|---|---|---|---|---|
| length_live_rec | **83.85** | **74.18** | **1237** | 27 |
| lsh_live_rec | 80.81 (−3.0) | 73.50 (−0.7) | 1300 (+5.1%) | 28 |
| random_split_live_rec | 80.37 (−3.5) | 71.60 (−2.6) | 1473 (+19%) | 40 |
| lsh_rounds_rec | 72.83 (−11.0) | 72.73 (−1.5) | 1315 (+6.3%) | 29 |
| (single_private, reference) | 83.86 | 72.83 | 1302 | 29 |

**Rule outcome: `length_live_rec`** (the only candidate within 1.0 point of the best GA and FGA).
`lsh_live_rec`'s GA gap comes from one dataset, Proxifier (51.0 vs 69.2); on the other 5 its GA is identical.
Final choice still to be confirmed by the user.

## Key results so far
- Length-based splitting loses nothing: `length_private` = `single_private` on all 6 datasets.
- Sharing helps: HPC `length_live` 225+132 vs 259+162 calls (−15%), 1.6× faster.
- Sharing matters most when splitting is bad: hash on Zookeeper 413+220 → 134+142 calls, GA 83 → 99; Linux 1647+1336 → 791+899.
- LibreLog is sensitive to the random sample: compare with `single_private`, not with serial.

## Where things are
- Plan: `docs/PLAN.md` · Changes to LibreLog: `DEVIATIONS.md` · Results: `results/<experiment>/NOTES.md`
- Experiment queue: `scripts/experiments.sh plans/<plan>.txt` · Plans: `plans/`
