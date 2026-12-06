# Gap analysis: base papers and how our plan addresses them

CS-895 BDA · Yashl Ammar (539245) · Zarshina Baltistani (498673)

Sources:
- **Papers:** LibreLog (ICSE 2025), LUNAR (FSE 2025; the PDF header says ASE '24, still to check), UNLEASH (ICSE 2025), MicLog (AAAI 2026).
- **Our reproductions:** `~/librelog-repro` and `~/lunar-repro`.
- **Our diagnostics D1/D2:** the proposal facts pack (`proposal_facts.md`, with its `csv/diagnostics.csv`).

Section numbers such as "§3.6" refer to the papers.

---

## 1. How each base paper works

| Paper | How it parses | How it scales |
|---|---|---|
| **LibreLog** | Grouping tree (length, then first tokens, then token similarity). Prompts Llama-3-8B with the 3 most diverse logs of a group, checks the answer by regex and retries up to 3 times. One global template memory lets known logs skip the LLM. Groups are processed shortest first (`evaluator.py:349`). | Not at all: one sequential process. |
| **LUNAR** | Two-level shards (length, then top-k tokens). Inside each length bucket it repeatedly takes the **largest** sub-bucket, builds contrastive log units (LCU), queries GPT-3.5 and applies the template to every bucket of that length (§3.5–3.6). | Whole length buckets only, one executor per bucket (§3.6). |
| **UNLEASH** | Fine-tuned RoBERTa (125M) with a parsing-tree cache; 32 labelled logs chosen by entropy from the first 20% of the data. | Blind file chunks, one cache per subprocess, merged at the end (§IV). |
| **MicLog** | Meta-trained Qwen2.5-3B; BM25-picked labelled examples; multi-level cache of recent templates (exact match, then pattern). | Not at all: assumes one ordered stream. |

---

## 2. Gaps

### LibreLog
- **L1. Sequential only.** On the large datasets most of the runtime is *not* the LLM. In Table II, grouping plus memory search take 78% of HDFS's time, 64% of Spark's and 38% of Thunderbird's, all single-threaded.
- **L2. Shared state that breaks when split.** One global memory and an incrementally built grouping tree. If the work is cut across workers, each worker loses the others' templates.

### LUNAR
- **U1. Speedup capped by the largest length bucket.** Our D2 diagnostic (cap = total logs ÷ largest bucket):

  | Dataset | Cap |
  |---|---|
  | Apache | 1.98× |
  | Proxifier | 2.08× |
  | Linux | 2.12× |
  | Zookeeper | 3.21× |
  | Mac | 7.80× |

  The paper itself measured 1191.4 s → 532.9 s, which is 2.24× with 8 executors. That is a mean over datasets, using the GPT-3.5 API, which can serve concurrent calls.
  - **This gap is our inference:** LUNAR's paper never attributes its speedup limit to the largest bucket. The D2 caps are what support it.
- **U2. Template conflicts if split finer.** §3.6: splitting below length level "can lead to template conflict, i.e., different templates being assigned to the same log". This is why the cap exists.
- **U3. No sharing across buckets.** Each executor works alone, on one machine.
- **U4. Depends on GPT-3.5.**
  - With our local Llama-3-8B, Zookeeper PA falls from 85.2 to 36.3.
  - Its prompt's variable examples include benchmark paths such as `/var/www/html/`.

### UNLEASH
- **N1. Blind chunking.** Similar logs land in different processes.
- **N2. Separate caches cost accuracy.** The separate caches are a deliberate choice "to avoid conflicts". §V-B: each executor's own cache "leads to a slight decrease in cache matched rate, resulting in a certain degree of inconsistency".
  - GA falls from about 0.95 to 0.87 at 32 processes. This is read from their Fig. 9 (no exact numbers in the text); check against the plot before quoting.
- **N3. Needs labels** (32), and assumes the first 20% of logs represents the rest.

### MicLog
- **M1. Part of its speed relies on locality.** Its LRU cache level works because similar logs recur close together in one stream, so splitting the stream weakens it. Its pattern cache does not depend on order.
- **M2. Needs labelled data;** no public code.

### Combined gap
No LLM log parser splits work finer than whole length buckets while keeping its template cache effective and its templates consistent. UNLEASH shows the cost of not doing so: lower GA.

---

## 3. How our plan addresses each gap

Step numbers refer to the 13-step pipeline in the proposal deck. Stage numbers refer to `PLAN.md`.

| Gap | What we do (pipeline step) | How we show it works |
|---|---|---|
| **L1** sequential | Spark runs reading, header extraction, masking, MapReduce word count and length grouping (steps 1–5), then parsing in parallel partitions | Wall-clock on HDFS, Spark and Thunderbird (non-LLM heavy); time per stage |
| **L2** shared state breaks | Redis template store; lookup order is local cache, then Redis, then LLM (steps 9–10) | LLM calls close to serial LibreLog, and far fewer than separate caches |
| **U1** length-bucket cap | MinHash/LSH keys plus salting split large buckets while keeping similar lines together (steps 6–8) | Stage 3 (ground truth, no GPU): skew, the new speedup cap, how often a template is split across partitions |
| **U2** template conflicts | Atomic claims in Redis (`SET NX` with a timeout): one worker creates the template, the others wait or recheck. MinHash reconciliation merges near-duplicates (step 11) | Template-conflict counter; GA and FGA against serial |
| **U3** no sharing | The same Redis store spans all partitions | Same as L2 |
| **U4** GPT-3.5 dependency | We build on LibreLog, which works with an open 8B model; every configuration uses the same local LLM | Fair comparison: same LLM, evaluator and hardware |
| **N1** blind chunks | LSH partitioning instead of blind chunks | Naive-hash baseline against LSH, same metrics |
| **N2** separate caches lose GA | Shared store plus reconciliation | "No sharing" variant (UNLEASH-style) against "Redis sharing": GA and calls |
| **N3 / M2** labels | Unsupervised, inherited from LibreLog | — |
| **M1** locality | The shared store doesn't depend on stream order; line order is restored after the shuffle | Not measured directly; MicLog isn't a baseline |

---

## 4. Limits of the plan (state these in the report)

1. **The GPU stays a queue.** One LLM server answers one request at a time, so LLM time doesn't shrink with more partitions.
   - Speedup comes only from the non-LLM work, which is why HDFS and Spark are the datasets that show it.
   - It is bounded by total time ÷ LLM time: about 1.9–3.6× for HDFS on our GPU.
   - Going past that bound needs batched LLM serving (`PLAN.md` §7).
   - Because LibreLog's grouping tree splits by length first, grouping each length bucket in parallel (`length_exact`) gives exactly serial's groups. That is the baseline LSH+Redis must beat.
2. **LLM calls can at best match serial LibreLog.** Serial LibreLog already has one global memory. The win is against split work with separate caches and against the length cap, not against serial LibreLog.
3. **PA problems are inherited** and affect every configuration equally (reproduction findings):
   - **F1:** the scorer's comma asymmetry.
   - **F2:** constants labelled as variables in the ground truth.
   - **F3:** 4-bit output artefacts.
4. **Templates rarely span lengths** (D1: 0–3% of logs; Proxifier 1.1% after preprocessing). Length partitioning therefore loses few cache hits: its problem is skew, not cache loss. Don't claim call savings over the LUNAR-style baseline unless the experiments show them.

---

## 5. Ideas checked and set aside

- **Ordering cache misses (largest or most frequent group first).** Already done: LUNAR picks the largest sub-bucket first (§3.6), and LibreLog has a fixed shortest-first order. Only the version across partitions (which partition the shared GPU serves next) is untested, and its benefit may be small.
- **Several groups per prompt.** None of the four papers does it. Check LogBatcher (ASE 2024) before claiming it is new.
