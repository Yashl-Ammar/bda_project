"""
Stage 1: preprocessing on Spark (pipeline steps 1-5 in docs/PLAN.md).

1. Read the raw log and number its lines in file order.
2. Extract headers with Loghub's format regex (LibreLog's evaluator.py:170-204):
   strip the line, match, skip lines that don't match, and number the
   matched lines 1..n as LineId.
3. Alignment check: join with the ground-truth CSV on LineId and count how
   often the extracted Content equals the CSV's Content, exactly and
   ignoring whitespace differences (Loghub-2.0's CSV collapses some repeated
   spaces; whitespace tokens are unaffected).
4. Parser input = the CSV's Content, which is exactly what LibreLog reads
   (evaluator.py:208). Mask it with LibreLog's regexes (each match becomes
   <*>) and split on whitespace (grouping.py:212, 248).
5. MapReduce word count: document frequency of each token (in how many lines
   it appears), excluding <*>.
6. Write Parquet partitioned by token length, so later stages can read one
   length bucket at a time.

Nothing is collected to the driver except small aggregates (length
histogram, counts, top tokens).
"""

from __future__ import annotations

import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipeline.config import dataset_files
from pipeline.librelog_settings import benchmark_settings, generate_logformat_regex

LOG_SCHEMA = T.StructType([
    T.StructField("LineId", T.LongType(), False),
    T.StructField("headers", T.MapType(T.StringType(), T.StringType()), True),
    T.StructField("extracted_content", T.StringType(), True),
])


def _extract_headers(log_format: str):
    """mapPartitions function: (line, index) -> (matched, headers, content)."""
    def f(rows):
        headers, regex = generate_logformat_regex(log_format)
        for line, idx in rows:
            try:
                m = regex.search(line.strip())
            except Exception:
                m = None
            if m:
                g = m.groupdict()
                content = g.pop("Content")
                yield (idx, True, g, content)
            else:
                yield (idx, False, None, None)
    return f


def _mask_and_tokenize(rex: list[str]):
    """mapPartitions function: rows with Content -> rows with masked text, tokens, length."""
    def f(rows):
        import regex as re
        from pipeline.librelog_settings import mask, tokenize
        compiled = [re.compile(r) for r in rex]
        for r in rows:
            content = r["Content"] or ""
            masked = mask(content, compiled)
            tokens = tokenize(masked)
            # plain tuple in OUT_SCHEMA order
            yield (r["LineId"], content, r["headers"], r["content_match"],
                   r["content_match_ws"], masked, tokens, len(tokens))
    return f


OUT_SCHEMA = T.StructType([
    T.StructField("LineId", T.LongType(), False),
    T.StructField("Content", T.StringType(), False),
    T.StructField("headers", T.MapType(T.StringType(), T.StringType()), True),
    T.StructField("content_match", T.BooleanType(), True),
    T.StructField("content_match_ws", T.BooleanType(), True),
    T.StructField("masked", T.StringType(), False),
    T.StructField("tokens", T.ArrayType(T.StringType()), False),
    T.StructField("length", T.IntegerType(), False),
])


def preprocess(spark: SparkSession, cfg: dict, system: str) -> dict:
    t0 = time.time()
    settings = benchmark_settings()[system]
    files = dataset_files(cfg, system)
    out_dir = Path(cfg["paths"]["preprocessed"]) / system
    sc = spark.sparkContext

    # 1-2. Raw log -> headers, LineId over matched lines only (as Loghub does)
    raw = sc.textFile(str(files["log"])).zipWithIndex()
    parsed = raw.mapPartitions(_extract_headers(settings["log_format"]))
    raw_lines = parsed.count()
    matched = (parsed.filter(lambda r: r[1])
               .zipWithIndex()  # keeps file order
               .map(lambda x: (x[1] + 1, x[0][2], x[0][3])))
    extracted = spark.createDataFrame(matched, LOG_SCHEMA)

    # 3. Ground truth: LineId + Content
    gt = (spark.read.option("header", True).option("escape", '"').csv(str(files["structured"]))
          .select(F.col("LineId").cast("long").alias("LineId"),
                  F.coalesce(F.col("Content"), F.lit("")).alias("Content")))

    joined = (gt.join(extracted, "LineId", "left")
              .withColumn("content_match",
                          F.col("extracted_content").isNotNull()
                          & (F.col("extracted_content") == F.col("Content")))
              # Loghub-2.0's CSV sometimes collapses repeated spaces; tokens are the same
              .withColumn("content_match_ws",
                          F.col("extracted_content").isNotNull()
                          & (F.regexp_replace(F.trim(F.col("extracted_content")), r"\s+", " ")
                             == F.regexp_replace(F.trim(F.col("Content")), r"\s+", " ")))
              .drop("extracted_content"))

    # 4. Mask and tokenize exactly as LibreLog does
    logs = spark.createDataFrame(joined.rdd.mapPartitions(_mask_and_tokenize(settings["regex"])),
                                 OUT_SCHEMA)
    (logs.repartition("length")
         .write.mode("overwrite").partitionBy("length").parquet(str(out_dir / "logs")))
    t_write = time.time()

    # Read back the written Parquet for all statistics (one scan, nothing recomputed)
    logs = spark.read.parquet(str(out_dir / "logs"))
    summary = logs.agg(F.count("*").alias("rows"),
                       F.sum(F.col("content_match").cast("int")).alias("content_matches"),
                       F.sum(F.col("content_match_ws").cast("int")).alias("content_matches_ws"),
                       F.sum(F.col("headers").isNull().cast("int")).alias("rows_without_headers"),
                       F.countDistinct("length").alias("distinct_lengths")).first()
    hist = {r["length"]: r["count"] for r in logs.groupBy("length").count().collect()}

    # 5. MapReduce word count: document frequency per token
    token_df = (logs.select("tokens").rdd
                .flatMap(lambda r: set(r[0]) - {"<*>"})
                .map(lambda t: (t, 1))
                .reduceByKey(lambda a, b: a + b))
    token_df_df = spark.createDataFrame(token_df, ["token", "doc_freq"])
    token_df_df.write.mode("overwrite").parquet(str(out_dir / "token_doc_freq"))
    token_df_df = spark.read.parquet(str(out_dir / "token_doc_freq"))
    distinct_tokens = token_df_df.count()
    top = [(r["token"], r["doc_freq"]) for r in
           token_df_df.orderBy(F.desc("doc_freq"), "token").limit(10).collect()]

    rows = summary["rows"]
    largest_len, largest = max(hist.items(), key=lambda kv: (kv[1], -kv[0]))
    return {
        "dataset": system,
        "raw_lines": raw_lines,
        "header_matched_lines": extracted.count(),
        "gt_rows": rows,
        "content_match": round(summary["content_matches"] / rows, 6),
        "content_match_ws": round(summary["content_matches_ws"] / rows, 6),
        "rows_without_headers": summary["rows_without_headers"],
        "distinct_lengths": summary["distinct_lengths"],
        "largest_bucket_len": largest_len,
        "largest_bucket_share": round(largest / rows, 4),
        "distinct_tokens": distinct_tokens,
        "top_tokens": top,
        "length_hist": dict(sorted(hist.items())),
        "seconds_write": round(t_write - t0, 1),
        "seconds_total": round(time.time() - t0, 1),
        "output": str(out_dir),
    }
