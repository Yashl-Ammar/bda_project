# Gap analysis: base papers and how our plan addresses them

CS-895 BDA · Yashl Ammar (539245) · Zarshina Baltistani (498673)

Sources:
- **Papers:** LibreLog (ICSE 2025), LUNAR (FSE 2025; the PDF header says ASE '24, still to check), UNLEASH (ICSE 2025), MicLog (AAAI 2026).
- **Our reproductions:** `~/librelog-repro` and `~/lunar-repro`.
- **Our diagnostics D1/D2:** all 14 datasets in `results/diagnostics/` (2026-12-06), including a speedup model from LibreLog's Table II. The 5 small datasets were first measured in the proposal facts pack (`proposal_facts.md`).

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

  | Dataset | Largest bucket | Cap |
  |---|---|---|
  | Apache | 50.5% | 1.98× |
  | Proxifier | 48.0% | 2.08× |
  | Linux | 47.1% | 2.12× |
  | BGL | 37.4% | 2.67× |
  | Zookeeper | 31.1% | 3.21× |
  | Spark | 25.3% | 3.96× |
  | OpenSSH | 22.2% | 4.50× |
  | Thunderbird | 21.4% | 4.67× |
  | HDFS | 19.1% | 5.23× |
  | Mac | 12.8% | 7.80× |

  The paper itself measured 1191.4 s → 532.9 s, which is 2.24× with 8 executors. That is a mean over datasets, using the GPT-3.5 API, which can serve concurrent calls.
  - **This gap is our inference:** LUNAR's paper never attributes its speedup limit to the largest bucket. The D2 caps are what support it.
  - **With one local GPU, the cap barely binds.** On the large datasets the largest bucket is only 19–25% of logs, and LLM calls run one at a time. Our model from Table II (`results/diagnostics/speedup_model_2026-12-06.csv`) gives:
    - At most 1.08–1.30× gain from splitting large buckets over length partitioning (HDFS 1.30×, Spark 1.26×, Thunderbird 1.08×), even with A100 timings and no overlap of LLM calls with grouping.
    - About 1.0× if LLM calls overlap with grouping, because length partitioning already keeps the GPU busy.
    - The cap would matter again with batched LLM serving, where LLM time shrinks.
- **U2. Template conflicts if split finer.** §3.6: splitting below length level "can lead to template conflict, i.e., different templates being assigned to the same log". This is why the cap exists.
- **U3. No sharing across buckets — the gap with the most evidence.** Each executor keeps its own templates. That loses cache hits whenever one template's logs have different token lengths, because a variable can span several tokens. D1, the share of logs whose true template spans more than one length after preprocessing:

  | Dataset | Logs | D1 |
  |---|---|---|
  | OpenSSH | 0.64M | **22.0%** |
  | HPC | 0.43M | **13.6%** |
  | Thunderbird | 16.6M | **9.5%** |
  | BGL | 4.6M | 3.6% |
  | Mac | 0.10M | 2.7% |
  | Spark | 16.1M | 2.4% |
  | the other 8 datasets | | 0–1.1% |

  On these datasets, separate caches per length bucket mean repeated LLM calls for the same template, and possibly different templates for the same event (template conflicts). LibreLog's serial memory avoids both, because it matches templates against logs of any length up to the template's own (§III-C).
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
Every LLM log parser that runs in parallel gives each worker its own template cache. LUNAR does it per length bucket and UNLEASH per chunk; LibreLog and MicLog don't run in parallel at all. No parser shares templates across workers. UNLEASH shows the cost in accuracy (lower GA), and our D1 diagnostic shows where length partitioning pays it: on OpenSSH, HPC and Thunderbird, 9.5–22% of logs belong to templates that span length buckets.

**Focus (decided 2026-12-06):**
- **Headline:** a shared template store that keeps LLM calls and template consistency at serial level where separate caches lose them.
- **Speed:** splitting large buckets (LSH plus salting) is kept as a BDA technique and a reported ablation, but on one GPU it is not expected to add much speed (U1).

---

## 3. How our plan addresses each gap

Step numbers refer to the 13-step pipeline in the proposal deck. Stage numbers refer to `PLAN.md`.

| Gap | What we do (pipeline step) | How we show it works |
|---|---|---|
| **L1** sequential | Spark runs reading, header extraction, masking, MapReduce word count and length grouping (steps 1–5), then parsing in parallel partitions | Wall-clock on HDFS, Spark and Thunderbird (non-LLM heavy); time per stage |
| **L2** shared state breaks | Redis template store; lookup order is local cache, then Redis, then LLM (steps 9–10) | LLM calls close to serial LibreLog, and far fewer than separate caches |
| **U1** length-bucket cap | MinHash/LSH keys plus salting split large buckets while keeping similar lines together (steps 6–8). Secondary: expected gain is small on one GPU | Stage 3 (no GPU): skew, measured grouping time per bucket, template split rate; `lsh_*` vs `length_*` methods |
| **U2** template conflicts | Atomic claims in Redis (`SET NX` with a timeout): one worker creates the template, the others wait or recheck. MinHash reconciliation merges near-duplicates (step 11) | Template-conflict counter; GA and FGA against serial |
| **U3** no sharing (**headline**) | The same Redis store spans all partitions | `length_live` vs `length_private` (same partitions, only sharing differs): LLM calls, duplicate calls, template conflicts, GA/FGA. Lead with OpenSSH, HPC and Thunderbird, where D1 is 9.5–22% |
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
2. **LLM calls can at best match serial LibreLog.** Serial LibreLog already has one global memory. The win is against split work with separate caches (`length_private`, `hash_private`), not against serial LibreLog.
3. **PA problems are inherited** and affect every configuration equally (reproduction findings):
   - **F1:** the scorer's comma asymmetry.
   - **F2:** constants labelled as variables in the ground truth.
   - **F3:** 4-bit output artefacts.
4. **The sharing gain depends on the dataset.** Templates span length buckets for 9.5–22% of logs on OpenSSH, HPC and Thunderbird, but for 0–1.1% on 8 of the 14 datasets. On those, sharing can't save much over length partitioning: report it per dataset, not as an average.
   - D1 counts logs. The number of extra LLM calls depends on how many template-and-length pairs there are; measure it in Stage 3.
5. **Splitting large buckets adds little speed on one GPU** (U1): at most 1.08–1.30× by our model, and about 1.0× if LLM calls overlap with grouping. This is a model; measure per-bucket grouping time in Stage 3 before reporting it.

---

## 5. Ideas checked and set aside

- **Ordering cache misses (largest or most frequent group first).** Already done: LUNAR picks the largest sub-bucket first (§3.6), and LibreLog has a fixed shortest-first order. Only the version across partitions (which partition the shared GPU serves next) is untested, and its benefit may be small.
- **Several groups per prompt.** None of the four papers does it. Check LogBatcher (ASE 2024) before claiming it is new.
