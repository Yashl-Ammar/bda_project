# Cache-Aware Distributed LLM Log Parsing — Implementation Plan

CS-895 Big Data Analytics · Fall 2026
Yashl Ammar (539245) · Zarshina Baltistani (498673)

Gaps in the base papers, and which part of this plan addresses each: [`GAP_ANALYSIS.md`](GAP_ANALYSIS.md).

---

## 1. Project summary

LLM log parsers (LibreLog, LUNAR, MicLog, UNLEASH) rely on a template cache to avoid expensive LLM calls. That cache breaks when the work is split across workers:

- **LibreLog** is fully sequential, with one global template memory.
- **LUNAR** parallelizes only by whole length buckets, so the largest bucket caps speedup at about 2–3×.
- **UNLEASH** splits work with a separate cache per process, and grouping accuracy (GA) drops from about 0.95 to 0.87 at 32 processes.

**Research question:** How can LLM log parsing be parallelized without losing cache effectiveness or template consistency?

**Approach:** LibreLog runs on Spark. Large length buckets are split with MinHash/LSH plus salting, and the partitions share a template store in Redis (atomic claims prevent duplicate LLM calls). Templates are then reconciled across partitions with MinHash.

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
- **Running the grouping tree per partition is a change to LibreLog's algorithm.** LibreLog builds one grouping tree incrementally in one process. A tree per partition gives different group boundaries than serial, which can change GA and call counts. Record it in a `DEVIATIONS.md` in this repo (as the reproduction does) and measure its effect against serial. This is the likeliest source of an accuracy drop.

- **LLM server concurrency.** With one GPU, partitions queue at the LLM server. Wall-clock speedup only appears if the server can batch requests from several partitions at once (e.g. vLLM). An RTX 3070 (8 GB) limits this. **Test it early**, because it decides what the wall-clock results can show.
- **Redis design choices:**
  - Atomic claim (e.g. `SET key NX` with a timeout) so a crashed claimer doesn't block the other partitions.
  - What other partitions do while a claim is pending: **wait** (simpler) or **continue and recheck** (faster).

---

## 3. Estimated time for the full 50M run

Based on LibreLog's paper (5.94 h for all of Loghub-2.0 on an A100, of which 4.28 h was LLM calls, roughly 15,000 calls) and our reproduction, which ran 1.8–3.9× slower on the RTX 3070.

| Run | Estimate |
|---|---|
| Serial LibreLog, full 50M | about 11–23 h |
| Parallel with Redis sharing | about 9–18 h (the GPU still handles about the same number of calls; Spark shortens the non-LLM work) |
| Parallel without sharing (naive hash, separate caches) | could be several times longer, because each partition rediscovers the same templates |

**Caveats:**

- The 1.8–3.9× slowdown was measured on small datasets. The first full dataset run will give the real figure.
- The full matrix (3 baselines plus about 6 variants) at 50M could take **one to two weeks of GPU time**.

**Suggested approach:**

- **Full 50M runs:** serial LibreLog, LUNAR-style length partitioning, naive hash partitioning, and the best Redis variant.
- **Ablations on a subset:** with and without LSH, with and without reconciliation, sharing between rounds.
- Extend the ablations to 50M if time allows.

---

## 4. Stages

| # | Stage | Output | Pipeline steps |
|---|---|---|---|
| 0 | **Setup:** repo structure, local Spark, Redis (apt system service), LLM server with a call counter, download Loghub-2.0, then run diagnostics D1/D2 on the large datasets (see below) | Working environment, README, D1/D2 for all 14 datasets | — |
| 1 | **Preprocessing on Spark:** ingest, extract headers with regex, mask, tokenize, MapReduce word count (broadcast to workers), group by length | Parquet of tokenized logs | 1–5 |
| 2 | **Serial LibreLog baseline:** connect it to the shared LLM server and count first and retry calls | Baseline numbers on small datasets | — |
| 3 | **Partitioning strategies:** naive hash, length-based (LUNAR-style), MinHash/LSH with salting, repartition and restore line order | Partition-quality report: skew, and how often a template is split across partitions (uses ground truth, no LLM) | 6–8 |
| 4 | **Parallel parsing without sharing:** separate cache per partition (UNLEASH-style) | "Cost of splitting" numbers | — |
| 5 | **Redis shared store:** local cache, then Redis, then LLM, with atomic claims; optional warm-up from a small sample | Core contribution | 9–10 |
| 6 | **Reconciliation and output:** MinHash merge of near-duplicate templates, structured logs written as Parquet | Final structured logs | 11–12 |
| 7 | **Evaluation harness:** standard Loghub-2.0 evaluator (GA, PA, FGA, FTA), LLM-call counts, template-conflict counter, timing | One script that scores any run | 13 |
| 8 | **Experiments:** all variants and wall-clock tests on small data, then the 50M headline runs | Results tables and plots | — |
| 9 | **Report and repo cleanup:** paper summary, architecture, dataset details, BDA techniques, comparative results | Final report and GitHub repo | — |

### Checkpoints

- **After the Stage 0 download:** run D1/D2 on HDFS, Spark, BGL and Thunderbird. Both need only the ground truth, no LLM (script: `~/librelog-repro/scripts/diagnostics.py`).
  - **D1:** the share of templates (and of their logs) whose logs have more than one token length. It shows how many cache hits length partitioning loses. On the 5 small datasets: 0–3% of logs.
  - **D2:** the share of logs in the largest length bucket. Speedup cap for length-only partitioning = total logs ÷ largest bucket. On the small datasets: 1.98–3.21×, Mac 7.80×.
  - **Why:** speedup is only possible on the large datasets, and we don't yet know whether the length cap binds there.
- **End of Stage 3:** revise the partitioning before spending GPU time unless **both** of these hold:
  - MinHash/LSH keeps templates together better than naive hashing.
  - The length-bucket cap (D2) is below the core count on at least one large dataset. Otherwise splitting large buckets has nothing to fix.
- **End of Stage 5:** if Redis sharing doesn't work on small datasets, switch to sharing between rounds.

### Order of work

- Stage 7 can be built in parallel with Stages 3–5.
- Stage 3 is cheap because it only uses ground truth and needs no LLM, so it's a good early win.

---

## 5. Experiment matrix

**Baselines**
- Serial LibreLog
- Naive hash partitioning (separate caches)
- LUNAR-style length partitioning

**Our variants**
- No sharing
- Sharing between rounds
- Live Redis sharing
- Each with and without LSH, and with and without reconciliation

**Metrics**
- Accuracy: GA, PA, FGA, FTA (standard evaluator)
- LLM calls: first calls and retries
- Template conflicts
- Wall-clock speedup

**Setup**
- Single-node Spark (12 cores)
- One shared LLM server: Llama-3-8B-Instruct, 4-bit, RTX 3070

---

## 6. Open questions

- [ ] Project deadline, to turn the stages into a schedule
- [ ] Is the RTX 3070 the only GPU available?
- [ ] Which stages does each of us own?
- [ ] Redis: should partitions wait on a pending claim, or continue and recheck?
- [ ] LLM server: vLLM (batching) or the current setup?
- [ ] Verify UNLEASH's GA drop (about 0.95 to 0.87 at 32 processes) against its Figure 9 before quoting it. The text gives no exact numbers.
- [ ] Research headline: consider sharpening it to "break the length-bucket cap while keeping serial-level LLM calls and accuracy". Deferred to report writing.

---

## 7. Optional extensions (after the course)

These could make the work publishable (workshop to second-tier venue). Nothing here is committed; decide after Stage 3.

1. **Empirical study of when splitting breaks templates.** D1/D2 and the Stage 3 partition-quality analysis across all 14 datasets: how often splitting divides a template, how skew limits speedup, which partitioning keeps templates together. Needs no GPU.
2. **Parser-agnostic sharing layer.** Apply the shared store to UNLEASH: same partitions, shared cache instead of separate ones. Test whether it recovers the GA it loses at 32 processes. The strongest single addition.
3. **Batched LLM serving.** vLLM with batching across partitions, plus prefix caching (every prompt shares the same system message and example). This is the only route to a large wall-clock speedup. Reported as a separate configuration, because batched outputs can differ slightly.

Ideas checked and set aside are listed in `GAP_ANALYSIS.md` §5.
