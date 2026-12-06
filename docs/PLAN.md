# Cache-Aware Distributed LLM Log Parsing — Implementation Plan

CS-895 Big Data Analytics · Fall 2026
Yashl Ammar (539245) · Zarshina Baltistani (498673)

Gaps in the base papers, and which part of this plan addresses each: [`GAP_ANALYSIS.md`](GAP_ANALYSIS.md).

---

## 1. Project summary

LLM log parsers (LibreLog, LUNAR, MicLog, UNLEASH) rely on a template cache to avoid expensive LLM calls. That cache breaks when the work is split across workers:

- **LibreLog** is fully sequential, with one global template memory.
- **LUNAR** parallelizes only by whole length buckets, so the largest bucket caps speedup at about 2–3×. This cap is our inference from the D2 diagnostic; LUNAR's paper doesn't name it.
- **UNLEASH** splits work with a separate cache per process (deliberately, "to avoid conflicts"). Grouping accuracy (GA) drops from about 0.95 to 0.87 at 32 processes; these numbers are read from its Fig. 9 and not yet verified.

**Research question:** How can LLM log parsing be parallelized without losing cache effectiveness or template consistency?

**Approach:** LibreLog runs on Spark, and the partitions share a template store in Redis (atomic claims prevent duplicate LLM calls). Large length buckets are split with MinHash/LSH plus salting, and templates are reconciled across partitions with MinHash.

**Focus (decided 2026-12-06, after D1/D2 on all 14 datasets):**
- **Headline:** sharing. A shared template store keeps LLM calls and template consistency at serial level where separate caches per worker lose them. The evidence is strongest on OpenSSH, HPC and Thunderbird, where 9.5–22% of logs belong to templates that span length buckets.
- **Speed:** splitting large buckets is kept as a BDA technique and a reported ablation. On one GPU it is modelled to add at most 1.08–1.30× over length partitioning. See `GAP_ANALYSIS.md` (U1, U3) and `results/diagnostics/`.

**Course requirements covered:**

- Spark/PySpark: partitioning, broadcast variables, Parquet output
- MapReduce: word count
- MinHash/LSH
- NoSQL: Redis
- Dataset: Loghub-2.0 (50M+ logs, 14 systems)

---

## 2. Decisions

| Topic | Decision |
|---|---|
| Main efficiency metric | **LLM-call count** (first calls and retries), because it doesn't depend on hardware |
| Wall-clock speedup | Also measured, on **full HDFS** (11M logs) once the pipeline is complete. Changed 2026-12-06 from "a smaller dataset". Small datasets spend most of their time on the LLM (93% of our Apache run), so no configuration can show a speedup on them. HDFS is large but cheap to parse: 274 s of LLM time out of 1,253 s in the LibreLog paper. A subset is worse, because a smaller sample spends a larger share of its time on the LLM. |
| Scale | Aim for the **full 50M-log run** (see the estimate in Section 3) |
| Template sharing | **Redis first**. Fallback: sharing between rounds (broadcast templates after each round) |
| Headline | **Sharing and consistency**, not speed (decided 2026-12-06). Main comparison: `length_live` vs `length_private` |
| Fair comparison | Every configuration uses the same LLM (Llama-3-8B-Instruct, 4-bit), the same standard Loghub-2.0 evaluator and the same hardware |

### Things to watch

- **Where speedup is possible.** One GPU answers one request at a time, so only the non-LLM work (grouping, memory search) can get faster. Its share of runtime varies a lot (LibreLog paper, Table II):

  | Dataset | Logs | LLM time | Non-LLM share of runtime |
  |---|---|---|---|
  | HDFS | 11.2M | 274 s | 78% |
  | Spark | 16.1M | 632 s | 64% |
  | Thunderbird | 16.6M | 5,344 s | 38% |
  | BGL | 4.6M | 858 s | 31% |
  | Apache (ours) | 52K | 49.2 s | 7% |

  The paper's overall "72% LLM time" is an average pulled up by small datasets with heavy LLM use (Mac, Proxifier). Plan wall-clock results around the large datasets.
- **Speedup bound (Amdahl).** Even with perfect parallelism of the non-LLM work, speedup ≤ total serial time ÷ LLM time. On the A100 that is 4.6× for HDFS. With our GPU 1.8–3.9× slower, it is about 1.9–3.6× for HDFS but only about 1.1–1.25× for BGL. Batching LLM requests (vLLM, §7) is the only way past this bound. Per-call cost also varies about 10×: about 1 s for short prompts, about 11 s on Proxifier (1,781.6 s for 157 calls).
- **LibreLog's grouping tree splits by length first** (`grouping.py:51-55`), and the whole grouping pass runs before any LLM call (`evaluator.py:456-458`).
  - So grouping each length bucket separately gives **exactly** the serial groups. This is the `length_exact` method in §5.
  - Hash or LSH splitting *within* a length bucket does change group boundaries. This changes LibreLog's algorithm: record it in a `DEVIATIONS.md` in this repo (as the reproduction does) and measure its effect against serial. It is the likeliest source of an accuracy drop.
  - Splitting along the tree's own path (length, then the first tokens) would barely change the groups. It is a cheap alternative to LSH; only overflow at the tree's `maxChild` limit depends on order.
- **Reproducibility.** `adaptive_random_sampling` uses Python's global random generator, so partitions would draw different samples than serial, and Redis races decide which partition calls first.
  - Fix: seed the sampling of each group from a hash of its key, in every method including `serial`. Record this as a deviation.
  - Repeat accuracy and call counts 3 times for the live-sharing methods, not only the timing runs.
- **Memory.** LibreLog holds all logs as a list, a pandas DataFrame and one dict per log (`evaluator.py:456-458`). On 16M-line datasets with 12 GB RAM, serial LibreLog itself may run out of memory, and serial is the reference. See the HDFS checkpoint in §4.
- **IDs across partitions.** `new_event` is a per-parser counter, and memory hits get EventId `"0"` (`llama_parser.py:615`). Template and event IDs need one global namespace (e.g. Redis `INCR`).
- **Redis design choices:**
  - **Claim key — must be defined before Stage 5.** A template doesn't exist until the LLM answers, so workers have to claim something that exists beforehand. Candidates: the grouping-tree leaf signature (length + first tokens), or a MinHash band. If one group is split across partitions and the halves share no key, only a Redis lookup *after* the first call finishes can stop the second call. Measure how often claims actually match (`claim_hit`).
  - Atomic claim (e.g. `SET key NX` with a timeout) so a crashed claimer doesn't block the other partitions.
  - What other partitions do while a claim is pending: **wait** (simpler, but serializes workers on an already serial GPU) or **continue and recheck** (faster).

---

## 3. Estimated time for the full 50M run

Based on LibreLog's paper (5.94 h for all of Loghub-2.0 on an A100, of which 4.28 h was LLM calls; the paper doesn't report call counts) and our reproduction, which ran 1.8–3.9× slower on the RTX 3070.

| Run | Estimate |
|---|---|
| Serial LibreLog, full 50M | about 11–23 h |
| Parallel with Redis sharing | about 9–18 h (the GPU still handles about the same number of calls; Spark shortens the non-LLM work) |
| Parallel without sharing (naive hash, separate caches) | could be several times longer, because each partition rediscovers the same templates |

**Caveats:**

- The 1.8–3.9× slowdown was measured on small, GPU-bound datasets. The large datasets are mostly CPU-bound (grouping, memory search), so it may not carry over. The serial HDFS run (§4 checkpoint) gives the first real figure.
- The full matrix at 50M could take **one to two weeks of GPU time**.
- `hash_private` could take more than 100 h at 50M, because every partition rediscovers the same templates. Estimate its cost from a sample instead of running it in full.

**Suggested approach:**

- **Full 50M runs:** serial LibreLog, `length_exact`, `length_private`, and the best Redis variant.
- **Ablations on a subset:** with and without LSH, with and without reconciliation, sharing between rounds.
- Extend the ablations to 50M if time allows.

---

## 4. Stages

| # | Stage | Output | Pipeline steps |
|---|---|---|---|
| 0 | **Setup:** repo structure, local Spark, Redis (apt system service), LLM server with a call counter, download Loghub-2.0, then run diagnostics D1/D2 on the large datasets (see below) | Working environment, README, D1/D2 for all 14 datasets | — |
| 1 | **Preprocessing on Spark:** ingest, extract headers with regex, mask, tokenize, MapReduce word count (broadcast to workers), group by length | Parquet of tokenized logs | 1–5 |
| 2 | **Serial LibreLog baseline:** connect it to the shared LLM server and count first and retry calls; then run serial on full HDFS with peak memory recorded | Baseline numbers on small datasets and HDFS | — |
| 3 | **Partitioning strategies:** naive hash, length-based (LUNAR-style), MinHash/LSH with salting, repartition and restore line order | Partition-quality report: skew, and how often a template is split across partitions (uses ground truth, no LLM) | 6–8 |
| 4 | **Parallel parsing without sharing:** separate cache per partition (UNLEASH-style) | "Cost of splitting" numbers | — |
| 5 | **Redis shared store:** local cache, then Redis, then LLM, with atomic claims; optional warm-up from a small sample | Core contribution | 9–10 |
| 6 | **Reconciliation and output:** MinHash merge of near-duplicate templates, structured logs written as Parquet | Final structured logs | 11–12 |
| 7 | **Evaluation harness:** standard Loghub-2.0 evaluator (GA, PA, FGA, FTA), LLM-call counts, template-conflict counter, timing | One script that scores any run | 13 |
| 8 | **Experiments:** all variants and wall-clock tests on small data, then the 50M headline runs | Results tables and plots | — |
| 9 | **Report and repo cleanup:** paper summary, architecture, dataset details, BDA techniques, comparative results | Final report and GitHub repo | — |

### Checkpoints

- **After the Stage 0 download:** run D1/D2 on HDFS, Spark, BGL and Thunderbird. Both need only the ground truth, no LLM (script: `~/librelog-repro/scripts/diagnostics.py`).
  - **D1:** the share of templates (and of their logs) whose logs have more than one token length. It shows how many cache hits length partitioning loses. On the 5 small datasets: 0–3% of logs. **Done 2026-12-06 for all 14:** OpenSSH 22.0%, HPC 13.6%, Thunderbird 9.5%, BGL 3.6%, the rest at most 2.7%.
  - **D2:** the share of logs in the largest length bucket. Speedup cap for length-only partitioning = total logs ÷ largest bucket. On the small datasets: 1.98–3.21×, Mac 7.80×.
  - **Why:** speedup is only possible on the large datasets, and we don't yet know whether the length cap binds there.
  - **Outcome (2026-12-06):** the largest buckets on the large datasets are only 19–25% of logs (caps 3.96–5.23×). The model gives at most 1.08–1.30× gain from splitting, and about 1.0× if LLM calls overlap with grouping. This led to the sharing focus in §1.
- **End of Stage 2 (serial on full HDFS):** the first large-data run. Record time per stage, LLM calls and peak memory (RSS).
  - If serial runs out of memory or thrashes swap at 11M lines, fix memory before planning the 16M-line datasets.
  - Use its real slowdown against the paper to redo the §3 estimates.
- **End of Stage 3:** revise the partitioning before spending GPU time unless **both** of these hold:
  - MinHash/LSH keeps templates together better than naive hashing and better than a random split of the same buckets.
  - On at least one large dataset, splitting is predicted to beat length partitioning by more than about 1.1×, using the model in `results/diagnostics/speedup_model_2026-12-06.csv` with measured values in place of line counts.
  - Estimate the cap from per-bucket **grouping time**, not line counts. Grouping cost depends on how many clusters a bucket has, not only on its size.
  - If this fails, it doesn't stop the project, since the headline is sharing. Keep the LSH methods as an ablation on HDFS and Spark only, and spend the GPU time on the sharing comparison.
  - Also measure the extra LLM calls that separate caches cause per length bucket: the number of extra template-and-length pairs, from ground truth. It predicts the `length_live` vs `length_private` gap.
- **Before Stage 5:** the claim key is defined (§2, Redis design choices).
- **End of Stage 5:** if Redis sharing doesn't work on small datasets, switch to sharing between rounds.

### Order of work

- Stage 7 can be built in parallel with Stages 3–5.
- Stage 3 is cheap because it only uses ground truth and needs no LLM, so it's a good early win.

---

## 5. Experiment matrix

Each method changes only partitioning, sharing or reconciliation; everything else is fixed in one config file. Matrix adapted from Zarshina's guideline (2026-12-02), plus three methods from the independent review (2026-12-06).

| Method | Partitioning | Sharing | Reconcile | What it tests |
|---|---|---|---|---|
| `serial` | 1 partition | none | no | Accuracy reference (original LibreLog) |
| `length_exact` | whole length bucket, grouping only | one global LLM loop over all groups | no | **The baseline to beat:** exactly serial's groups, calls and accuracy, with grouping in parallel |
| `hash_private` | hash of line ID | separate caches | no | Cost of blind splitting (UNLEASH-style) |
| `length_private` | whole length bucket | separate caches | no | LUNAR-style baseline and its speedup cap |
| `length_live` | whole length bucket | live Redis + claims | no | **Headline:** does sharing alone recover serial calls and consistency? Same partitions as `length_private` |
| `hash_live` | hash | live Redis | no | Does sharing alone fix duplicate calls? |
| `random_split_live` | length buckets, large ones split at random (salting without LSH) | live Redis + claims | no | What LSH adds over plain salting |
| `lsh_private` | LSH + salting | separate caches | no | Does LSH alone keep similar lines together? |
| `lsh_rounds` | LSH + salting | between rounds | no | Cheaper sharing variant |
| `lsh_live` | LSH + salting | live Redis + claims | no | Live sharing |
| `lsh_live_rec` | LSH + salting | live Redis + claims | yes | Full design |
| `serial_rec` | 1 partition | none | yes | Control: what reconciliation alone does to serial output |

**Runs**
- **Accuracy:** all methods on the 5 small datasets, plus **OpenSSH and HPC** (0.64M and 0.43M logs; D1 22.0% and 13.6%). LSH variants also on HDFS, because the small datasets have buckets too small to test splitting.
- **Sharing headline at scale:** `serial`, `length_private` and `length_live` on Thunderbird (D1 9.5%, 16.6M logs), if serial fits in memory (HDFS checkpoint).
- **Scaling:** `serial`, `length_exact`, `length_private` and `lsh_live_rec` on HDFS and **Spark** (64% non-LLM), with 2, 4, 8 and 12 workers. Spark replaces BGL, whose Amdahl bound on our GPU is only about 1.1–1.25×. If Spark doesn't fit in memory (HDFS checkpoint), fall back to BGL and report its bound.
- **Fallback if GPU time runs short:** only those 4 methods on the large datasets.

**Metrics**
- **Accuracy:** GA, PA, FGA, FTA (standard evaluator).
- **Efficiency (headline, hardware-independent):**
  - LLM calls, first and retry.
  - Duplicate LLM calls: the same template requested more than once.
  - Cache-hit lines: local cache and Redis.
  - LLM tokens, prompt and output. Call cost varies about 10×, so tokens are the fairer cost measure. The server already logs them.
  - `claim_hit`: the share of LLM-bound groups whose claim key matched an existing claim.
- **Consistency:**
  - Template conflicts, meaning true events that received more than one template, and how many of those span workers.
  - Template count vs ground truth.
  - Reconciliation merge precision: wrong merges (different true events merged) and missed merges, checked against ground truth.
- **Partition quality (Stage 3, no LLM):** template split rate (share of true templates whose logs land in more than one partition) and skew.
- **Time:**
  - per-stage seconds, slowest partition, speedup over `serial`.
  - Predicted speedup bound (Amdahl, §2) next to the measured speedup, for each dataset.
  - `balance_cap`: total lines ÷ the busiest worker's lines.
  - `claim_deferred`: how often a worker waited on a claim.
  - GPU busy share (total generation time ÷ wall-clock) and mean queue wait per call. Both come from the server's call log.
  - Redis round-trips and their latency.
- **Resources:** peak memory (RSS) per stage, for the Spark driver and executors.

**Fairness rules**
- Same model, 4-bit, greedy decoding, and LibreLog's prompt and parameters from the reproduction.
- Sampling seeded per group from a hash of the group key, in every method including `serial` (§2, Reproducibility).
- Same header formats, masking and post-processing for every method.
- Tune `salt_factor`, `lsh_num_perm` and `jaccard_threshold` with the Stage 3 metrics (no LLM) on a sample of a large dataset, then freeze them for all datasets. Not on Apache: it has only 29 templates and is part of the reported results.
- Timing runs: repeat 3 times and report the median. Live-sharing methods: also repeat accuracy and call counts 3 times, because Redis races vary between runs.
- Fresh Redis namespace per run.
- Record the commit hash that produced each result.

**Validation checks**
- **Alignment check:** Spark's header extraction must reproduce Loghub's own line numbering (content match = 1.0). Otherwise evaluation is silently misaligned.
- **Serial baseline on Spark matches the reproduction:** Zookeeper GA about 99.3 with 76 templates, Apache GA 100.0 with 29 templates. Record any gap and its cause.

**Setup**
- Single-node Spark (12 cores).
- One shared LLM server: Llama-3-8B-Instruct, 4-bit, RTX 3070.
- Optional extra BDA technique: a Hadoop Streaming word count that must give the same token counts as the Spark version.

---

## 6. Open questions

- [ ] Project deadline, to turn the stages into a schedule
- [ ] Is the RTX 3070 the only GPU available?
- [ ] Which stages does each of us own? Suggested in Zarshina's guideline: Yashl owns the parser side (steps 9–11 and the LLM server), and Zarshina owns the Spark side (steps 1–8, MapReduce, evaluation). Not yet agreed.
- [ ] Redis: should partitions wait on a pending claim, or continue and recheck?
- [ ] LLM server: vLLM (batching) or the current setup?
- [ ] Verify UNLEASH's GA drop (about 0.95 to 0.87 at 32 processes) against its Figure 9 before quoting it. The text gives no exact numbers.
- [ ] LUNAR's venue: the PDF's page header says ASE '24, while our slides and `GAP_ANALYSIS.md` say FSE 2025. Check the published version.
- [ ] Redis claim key: grouping-tree leaf signature or MinHash band? Must be decided before Stage 5.
- [ ] Research headline wording: the focus is now sharing (§1). Candidate wording: "a shared template store keeps serial-level LLM calls and template consistency when LLM log parsing runs in parallel". Finalize during report writing.

---

## 7. Optional extensions (after the course)

These could make the work publishable (workshop to second-tier venue). Nothing here is committed; decide after Stage 3.

1. **Empirical study of when splitting breaks templates.** D1/D2 and the Stage 3 partition-quality analysis across all 14 datasets: how often splitting divides a template, how skew limits speedup, which partitioning keeps templates together. Needs no GPU.
2. **Parser-agnostic sharing layer.** Apply the shared store to UNLEASH: same partitions, shared cache instead of separate ones. Test whether it recovers the GA it loses at 32 processes. The strongest single addition.
3. **Batched LLM serving.** vLLM with batching across partitions, plus prefix caching (every prompt shares the same system message and example). This is the only route past the Amdahl bound in §2. Reported as a separate configuration, because batched outputs can differ slightly.

Ideas checked and set aside are listed in `GAP_ANALYSIS.md` §5.
