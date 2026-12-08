# Stage 2: serial LibreLog baseline (method `serial`)

## serial_serial-seed42.csv

- **Command:** `python scripts/run_serial.py Apache Zookeeper Linux Proxifier Mac` (run `serial-seed42`, seed 42, K=3, self-reflection on). The first session was stopped deliberately when it reached Mac (3–6 h of GPU); the other 10 datasets were added later by the same command, see *Full baseline* below. The file now has all 14 datasets.
- **Code:** commit `b3256ee` for these 4 datasets (per-row commit in the `commit` column). LibreLog's own code from `~/librelog-repro/parser` (read only) runs through `pipeline/librelog_bridge.py` on the shared LLM server (Llama-3-8B-Instruct, 4-bit NF4, greedy, max_new_tokens 1024).
- **Hardware:** RTX 3070 8 GB, WSL2 with 12 GB RAM.
- **Date:** 2026-12-06, 20:22–21:12.

### Validation against the LibreLog reproduction: identical on all 4 datasets

| Dataset | LLM calls (first + retry), ours = reproduction | Own-scorer GA / PA, ours = reproduction |
|---|---|---|
| Apache | 28 + 15 | 100.0 / 86.19 |
| Zookeeper | 56 + 30 | 99.32 / 84.90 |
| Linux | 320 + 205 | 92.68 / 88.01 |
| Proxifier | 47 + 110 | 69.23 / 78.98 |

Running LibreLog through the shared server changes nothing. Checkpoint/resume was also verified: an Apache run interrupted at group 12 of 29 and resumed gave identical results.

### Standard Loghub-2.0 evaluator (norm variant), GA / PA / FGA / FTA

| Dataset | GA | PA | FGA | FTA |
|---|---|---|---|---|
| Apache | 100.0 | 74.9 | 100.0 | 58.6 |
| Zookeeper | 99.4 | 80.8 | 90.4 | 67.5 |
| Linux | 93.6 | 21.1 | 77.1 | 35.1 |
| Proxifier | 69.2 | 0.0 | 28.6 | 4.1 |

Apache and Zookeeper equal the reproduction's standard scores.

**Why standard PA is much lower than LibreLog's own PA on Linux and Proxifier:**

1. **LibreLog removes commas from logs before prompting** (`adaptive_random_sampling` calls `.replace(",", "")`), so its templates have no commas. LibreLog's own scorer strips `,` and `.` from the ground truth too; the standard evaluator requires an exact match.
   - Proxifier's templates are full of commas: `<*> close, <*> bytes sent, ...` is predicted as `<*> close <*> bytes sent ...`.
   - Linux: `Out of Memory: Killed process <*> (<*>).` is predicted without the final `.` (10,404 logs).
2. **Model artefacts already documented in the reproduction (F3):**
   - Proxifier keeps the host `proxy.cse.cuhk.edu.hk` literal.
   - Proxifier wraps variables in angle brackets (`<(.*?) bytes>`).
3. **Parts the ground truth treats as variables are kept or dropped:**
   - Linux `check pass; user unknown` (F2: the ground truth labels a constant as a variable).
   - Linux `connection from <*> (<*>) at <*>` predicted without the parenthesized part.

These are properties of LibreLog and of the model, so they apply equally to every method in this project. Comparisons between methods stay valid; absolute PA must be quoted with this explanation.

### Time

| Dataset | Time (s) |
|---|---|
| Apache | 57 |
| Zookeeper | 100 |
| Linux | 939 |
| Proxifier | 1,792 |

Total about 49 min of GPU. A few answers run to the 1,024-token limit (about 60 s each). On Linux, 3 of 434 calls took 193 s of its 613 s of generation.

## Full baseline: all 14 datasets (completed 2026-12-08)

The remaining 10 datasets were run with the same command and settings through
`scripts/run_serial_queue.sh` (one process per dataset under `/usr/bin/time -v`),
started unattended by `scripts/overnight.sh` and `scripts/keepalive.sh`.
The `commit` column records the code for each row. `-dirty` only means this
results CSV itself had uncommitted rows at the time; no code was modified.

### Results, standard evaluator (norm variant) and LibreLog's own scorer

| Dataset | Logs | Groups | Calls first + retry | GA | PA | FGA | FTA | Own GA / PA | Time (s) | Peak RSS (GB) |
|---|---|---|---|---|---|---|---|---|---|---|
| Apache | 51,978 | 29 | 28 + 15 | 100.0 | 74.9 | 100.0 | 58.6 | 100.0 / 86.2 | 57 | – |
| Zookeeper | 74,273 | 77 | 56 + 30 | 99.4 | 80.8 | 90.4 | 67.5 | 99.3 / 84.9 | 100 | – |
| Linux | 23,921 | 441 | 320 + 205 | 93.6 | 21.1 | 77.1 | 35.1 | 92.7 / 88.0 | 939 | – |
| Proxifier | 21,320 | 57 | 47 + 110 | 69.2 | 0.0 | 28.6 | 4.1 | 69.2 / 79.0 | 1,792 | – |
| OpenSSH | 638,947 | 40 | 40 + 30 | 42.8 | 24.7 | 70.1 | 36.4 | 39.7 / 27.8 | 150 | 1.4 |
| HPC | 429,988 | 321 | 259 + 157 | 84.4 | 96.1 | 64.6 | 53.3 | 84.4 / 97.3 | 4,868 | 1.0 |
| HDFS | 11,167,740 | 46 | 46 + 21 | 82.3 | 85.3 | 87.0 | 58.7 | 100.0 / 100.0 | 2,719 | 10.3 |
| BGL | 4,631,261 | 414 | 304 + 178 | 91.0 | 81.0 | 78.7 | 55.4 | 90.8 / 93.8 | 1,317 | 4.1 |
| Hadoop | 179,993 | 322 | 230 + 153 | 93.3 | 69.9 | 92.3 | 49.9 | 93.6 / 85.5 | 838 | 0.8 |
| HealthApp | 212,394 | 27,996 | 123 + 59 | 99.1 | 89.6 | 92.9 | 61.0 | 86.2 / 96.9 | 2,264 | 0.8 |
| OpenStack | 207,632 | 7,221 | 2,622 + 32 | 80.1 | 14.5 | 62.5 | 27.1 | 82.1 / 85.9 | 2,754 | 0.9 |
| Mac | 100,314 | 3,926 | 901 + 1,135 | 80.2 | 38.7 | 77.5 | 29.3 | 81.1 / 57.9 | 13,311 | 0.75 |
| Spark | 16,075,117 | 258 | 227 + 157 | 88.4 | 79.8 | 81.5 | 41.0 | 88.6 / 85.4 | 4,726 | 11.1 |
| Thunderbird | 16,601,745 | 8,254 | 1,284 + 705 | 65.9 | 40.3 | 84.7 | 34.1 | 75.9 / 60.3 | 11,137 | 10.9 |

The 4 small datasets ran in one process, so they have no separate peak-RSS figure.
Total: 6,447 first + 2,797 retry LLM calls, about 13 h of compute.

### Observations for the report

- **Memory is the limit on the large datasets.** Serial LibreLog peaks at 10–11 GB RSS on
  HDFS, Spark and Thunderbird (WSL has 12 GB). Most of it is LibreLog's in-memory grouping
  tree and per-log Python objects, so it grows with the number of logs, not with LLM calls.
  Grouping alone takes 800–1,200 s on these three datasets.
- **Call counts follow the number of groups, not the number of logs.** HDFS (11M logs) needs
  67 calls; Mac (100K logs) needs 2,036 because it has 3,926 groups. On Mac, and on Proxifier,
  retries exceed first calls.
- **OpenStack:** 2,622 first calls but only 32 retries for 7,221 groups. Most groups get their
  own call because their templates differ only in variable parts that the ±1-word memory window
  does not match.
- **Own vs standard scorer.** LibreLog's scorer removes `,` and `.` and is more lenient (see above).
  HDFS is the extreme case: 100% on its own scorer, 82.3 / 85.3 GA / PA standard.

### Incidents (no effect on the results)

- **2026-12-07 01:32, process killed.** While serial Spark (16M logs) was running in swap,
  Claude Code's memory-pressure reaper killed the queue and the LLM server. Spark resumed later
  from its checkpoint (220 of 258 groups; `resumes` = 1). Grouping was redone on resume, so
  Spark's time includes grouping twice (about 1,200 s extra). Long runs have been started
  detached with `setsid nohup` ever since.
- **2026-12-07 13:31, power cut.** Mac's result file was left shorter than its checkpoint
  recorded (unsynced data lost). That led to `pipeline/durable.py` (commit 0ca7bd7): files are
  fsynced before every checkpoint, and damaged outputs are detected on resume. On the restart,
  Mac was detected as damaged automatically, moved to `runs/serial/serial-seed42/Mac.damaged-20261207-232445`,
  and run again from scratch. Spark's checkpoint was intact.
- Logs: `runs/overnight.log`, `runs/overnight-2026-12-07-powercut.log`, `runs/keepalive*.log`.
