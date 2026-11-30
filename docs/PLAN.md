# Cache-Aware Distributed LLM Log Parsing — Implementation Plan

CS-895 Big Data Analytics · Fall 2026
Yashl Ammar (539245) · Zarshina Baltistani (498673)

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
| Wall-clock speedup | Also measured, on a **smaller dataset** once the pipeline is complete |
| Scale | Aim for the **full 50M-log run** (see the estimate in Section 3) |
| Template sharing | **Redis first**. Fallback: sharing between rounds (broadcast templates after each round) |
| Fair comparison | Every configuration uses the same LLM (Llama-3-8B-Instruct, 4-bit), the same standard Loghub-2.0 evaluator and the same hardware |

### Things to watch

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
| 0 | **Setup:** repo structure, local Spark, Redis (Docker), LLM server with a call counter, download Loghub-2.0 | Working environment, README | — |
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

- **End of Stage 3:** if MinHash/LSH doesn't keep templates together better than naive hashing, revise the partitioning before spending GPU time.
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
