# Stage 1: preprocessing on Spark

## preprocess_2026-12-06.csv and top_tokens_2026-12-06.csv

- **Command:** `python scripts/preprocess.py` (`make preprocess`), all 14 systems, smallest first.
- **Code:** commit `b51afc3` (clean; recorded in every row).
- **Hardware:** WSL2, 12 GB RAM, Spark `local[6]`, 4 GB driver memory. LLM server stopped during the run.
- **Run time:** 21 min 47 s wall-clock. About 20 s per million lines on the large datasets: BGL 116 s, HDFS 245 s, Spark 325 s, Thunderbird 515 s.
- **Memory:** at least 6.7 GB of RAM stayed available (checked during the HDFS run).
- **Output:** Parquet in `data/preprocessed/<System>/` (2.0 GB, git-ignored):
  - `logs/`: partitioned by token `length`. Columns: `LineId`, `Content` (parser input), `headers` (map), `content_match`, `content_match_ws`, `masked`, `tokens`, `length`.
  - `token_doc_freq/`: the number of lines each token appears in, excluding `<*>` (MapReduce word count).
- **Result: all 14 datasets pass validation.**
  - The raw log line count, the number of lines whose header regex matched, and the ground-truth CSV row count are equal for every dataset: 50,416,623 logs.
  - Every length histogram equals the independent D1/D2 diagnostic (`results/diagnostics/`), so masking and tokenizing match LibreLog exactly.

### Alignment check (`content_match`)

- **What is compared:** the message extracted by Spark's header regex against the `Content` of the same `LineId` in Loghub-2.0's ground truth.
- **Parser input is always the CSV's `Content`,** exactly what LibreLog reads (`evaluator.py:208`), so the differences below cannot change any result.
- **Exact match:** 0.72 (OpenSSH) to 1.0. The differences are repeated spaces, which Loghub-2.0 collapses in its CSV. Whitespace tokens are unaffected.
- **Ignoring whitespace (`content_match_ws`):** 1.0 on 12 datasets. The remaining differences are Loghub-2.0's own cleaning:
  - **Mac, 20 lines:** non-ASCII text (a Chinese system error message) replaced by `<N/ASCII>` in the CSV. Example: LineId 9172.
  - **BGL, 4 lines:** the CSV message stops at a NUL byte (`\x00`) present in the raw log. Example: LineId 4113275.

### Findings

- **LibreLog's own copy of Loghub's header regex function** (`evaluator.py:222`) raises `bad escape \s` with the `regex` module it imports. It never runs, because LibreLog reads `Content` from the CSV. `pipeline/librelog_settings.py` writes the escape correctly and yields Loghub's intended regex (runs of spaces become `\s+`).
- **Distinct tokens vary a lot:** 4.1K (Zookeeper) to 3.57M (Spark). Spark's messages contain many unique names and paths that LibreLog's masks don't catch. This matters for the size of anything broadcast from the word count in Stage 3.
- **Total of 50,416,623 logs:** 3 more than LibreLog's Table II (50,416,620). Apache, HPC and OpenSSH each have one more ground-truth row than the paper lists; their raw logs have no final line break.
