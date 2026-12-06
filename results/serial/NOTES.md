# Stage 2: serial LibreLog baseline (method `serial`)

## serial_serial-seed42.csv

- **Command:** `python scripts/run_serial.py Apache Zookeeper Linux Proxifier Mac` (run `serial-seed42`, seed 42, K=3, self-reflection on). The run was stopped deliberately when it reached Mac (3–6 h of GPU), before any Mac group was parsed. Mac is not in the file.
- **Code:** commit `b3256ee`. LibreLog's own code from `~/librelog-repro/parser` (read only) runs through `pipeline/librelog_bridge.py` on the shared LLM server (Llama-3-8B-Instruct, 4-bit NF4, greedy, max_new_tokens 1024).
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
