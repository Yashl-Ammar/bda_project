"""
Stage 3: partitioning strategies (pipeline steps 6-8 in docs/PLAN.md).

Every strategy gives each log a partition number `part` in 0..P-1. A
partition is the unit one worker parses with one template cache, so a
template whose logs land in several partitions can cost one LLM call per
partition when the caches are private.

Strategies:
- hash          part = hash(LineId) mod P. Blind split (UNLEASH-style).
- length        whole length buckets (LUNAR-style), packed onto the P
                partitions largest first (LPT). LibreLog's grouping tree splits
                by length first, so this never splits one of its groups.
- random_split  like length, but buckets larger than the target size are cut
                into ceil(size / target) pieces by hash(LineId) (salting only).
- lsh           like length, but large buckets are first clustered with
                MinHash/LSH, then only clusters still larger than the target
                are salted. Clustering uses each log's *frequent* tokens: tokens
                whose document frequency (the Stage 1 MapReduce word count) is
                at least lsh_token_min_frac of all logs. Rare tokens are mostly
                variables, so logs of one template get (nearly) the same set.
                MinHash/LSH (datasketch) runs on the driver over the distinct
                (length, token set) pairs of the large buckets, which are few,
                and connected components of LSH matches become clusters.

Target size = total logs / (P * salt_factor). All assignment tables are
small and are broadcast to the workers.
"""

from __future__ import annotations

import heapq
import math
from collections import defaultdict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from pipeline.config import dataset_files

METHODS = ("hash", "length", "random_split", "lsh")
MAX_DISTINCT_SETS = 300_000   # guard for the driver-side LSH step


def params(cfg: dict) -> dict:
    p = cfg.get("partitioning") or {}
    return {
        "salt_factor": float(p.get("salt_factor") or 1.0),
        "lsh_num_perm": int(p.get("lsh_num_perm") or 64),
        "lsh_threshold": float(p.get("lsh_threshold") or 0.5),
        "lsh_token_min_frac": float(p.get("lsh_token_min_frac") or 1e-4),
    }


def load_logs(spark: SparkSession, cfg: dict, system: str, with_truth: bool = True,
              content: bool = False) -> DataFrame:
    """LineId, length, tokens, h (+ Content) (+ EventId, EventTemplate from the ground truth)."""
    base = cfg["paths"]["preprocessed"] / system
    cols = ["LineId", "length", "tokens"] + (["Content"] if content else [])
    df = spark.read.parquet(str(base / "logs")).select(*cols)
    df = df.withColumn("h", F.xxhash64("LineId"))
    if with_truth:
        gt = (spark.read.option("header", True).option("escape", '"')
              .csv(str(dataset_files(cfg, system)["structured"]))
              .select(F.col("LineId").cast("long").alias("LineId"), "EventId",
                      *(["EventTemplate"] if content else [])))
        df = df.join(gt, "LineId", "left")
    return df


def _lpt(units: dict, P: int) -> dict:
    """Longest-processing-time packing: biggest unit to the least-loaded partition."""
    heap = [(0, p) for p in range(P)]
    out = {}
    for u, size in sorted(units.items(), key=lambda kv: (-kv[1], str(kv[0]))):
        load, p = heapq.heappop(heap)
        out[u] = p
        heapq.heappush(heap, (load + size, p))
    return out


def _frequent_set_udf(spark, cfg, system, n_logs, min_frac):
    tdf = spark.read.parquet(str(cfg["paths"]["preprocessed"] / system / "token_doc_freq"))
    min_df = max(2, math.ceil(min_frac * n_logs))
    frequent = {r["token"] for r in tdf.filter(F.col("doc_freq") >= min_df).select("token").collect()}
    bc = spark.sparkContext.broadcast(frequent)

    @F.udf(T.StringType())
    def fset(tokens):
        s = bc.value
        return " ".join(sorted({t for t in tokens if t in s}))
    return fset, min_df, len(frequent)


def _lsh_clusters(sets_by_len: dict, num_perm: int, threshold: float) -> dict:
    """{length: [token-set strings]} -> {(length, set): cluster id}, via MinHash/LSH."""
    from datasketch import MinHash, MinHashLSH
    out = {}
    for length, sets in sets_by_len.items():
        lsh = MinHashLSH(threshold=threshold, num_perm=num_perm)
        parent = list(range(len(sets)))

        def find(i):
            while parent[i] != i:
                parent[i] = parent[parent[i]]
                i = parent[i]
            return i
        for i, s in enumerate(sets):
            m = MinHash(num_perm=num_perm, seed=1)
            toks = s.split() or ["<empty>"]
            m.update_batch([t.encode() for t in toks])
            for j in lsh.query(m):
                ri, rj = find(i), find(j)
                if ri != rj:
                    parent[max(ri, rj)] = min(ri, rj)
            lsh.insert(i, m)
        for i, s in enumerate(sets):
            out[(length, s)] = find(i)
    return out


def assign(spark: SparkSession, cfg: dict, system: str, df: DataFrame, method: str, P: int):
    """Return (df with an integer column `part`, info dict)."""
    if method not in METHODS:
        raise ValueError(method)
    prm = params(cfg)
    info = {"method": method, "P": P}
    if method == "hash":
        return df.withColumn("part", F.pmod(F.col("h"), F.lit(P)).cast("int")), info

    sizes = {r["length"]: r["count"] for r in df.groupBy("length").count().collect()}
    n = sum(sizes.values())
    target = n / (P * prm["salt_factor"])
    large = {L for L, c in sizes.items() if c > target}
    info.update(n_logs=n, target=round(target), large_buckets=len(large))

    if method == "length" or not large:
        part_of = _lpt({("L", L): c for L, c in sizes.items()}, P)
        m = spark.sparkContext.broadcast({L: part_of[("L", L)] for L in sizes})
        f = F.udf(lambda L: m.value[L], T.IntegerType())
        info["units"] = len(sizes)
        return df.withColumn("part", f("length")), info

    if method == "random_split":
        units, k_of = {}, {}
        for L, c in sizes.items():
            k = math.ceil(c / target) if L in large else 1
            k_of[L] = k
            for i in range(k):
                units[(L, i)] = c / k
        part_of = _lpt(units, P)
        bk, bp = spark.sparkContext.broadcast(k_of), spark.sparkContext.broadcast(part_of)

        @F.udf(T.IntegerType())
        def f(L, h):
            return bp.value[(L, h % bk.value[L])]
        info["units"] = len(units)
        return df.withColumn("part", f("length", "h")), info

    # lsh
    fset, min_df, n_freq = _frequent_set_udf(spark, cfg, system, n, prm["lsh_token_min_frac"])
    info.update(token_min_df=min_df, frequent_tokens=n_freq)
    big = df.filter(F.col("length").isin(list(large))).withColumn("fs", fset("tokens"))
    dist = big.groupBy("length", "fs").count()
    n_dist = dist.count()
    info["distinct_sets"] = n_dist
    if n_dist > MAX_DISTINCT_SETS:
        raise RuntimeError(f"{system}: {n_dist} distinct token sets; raise lsh_token_min_frac")
    rows = dist.collect()
    sets_by_len = defaultdict(list)
    for r in rows:
        sets_by_len[r["length"]].append(r["fs"])
    cl = _lsh_clusters(sets_by_len, prm["lsh_num_perm"], prm["lsh_threshold"])
    csize = defaultdict(int)
    for r in rows:
        csize[(r["length"], cl[(r["length"], r["fs"])])] += r["count"]
    units, k_of = {}, {}
    for L, c in sizes.items():
        if L not in large:
            units[("L", L, 0)] = c
    for (L, c_id), c in csize.items():
        k = max(1, math.ceil(c / target))
        k_of[(L, c_id)] = k
        for i in range(k):
            units[(L, c_id, i)] = c / k
    part_of = _lpt(units, P)
    info.update(units=len(units), lsh_clusters=len(csize),
                salted_clusters=sum(1 for k in k_of.values() if k > 1))
    sc = spark.sparkContext
    b_small = sc.broadcast({L: part_of[("L", L, 0)] for L in sizes if L not in large})
    b_cl, b_k, b_p = sc.broadcast(cl), sc.broadcast(k_of), sc.broadcast(part_of)

    @F.udf(T.IntegerType())
    def f(L, fs, h):
        if fs is None:
            return b_small.value[L]
        c_id = b_cl.value[(L, fs)]
        return b_p.value[(L, c_id, h % b_k.value[(L, c_id)])]
    out = df.withColumn("fs", F.when(F.col("length").isin(list(large)), fset("tokens")))
    return out.withColumn("part", f("length", "fs", "h")).drop("fs"), info


def quality(df: DataFrame, P: int) -> dict:
    """Partition quality against the ground truth (no LLM)."""
    sizes = [r["count"] for r in df.groupBy("part").count().collect()]
    n = sum(sizes)
    per_t = (df.groupBy("EventId")
             .agg(F.countDistinct("part").alias("parts"), F.count("*").alias("logs"))
             .agg(F.count("*").alias("templates"),
                  F.sum(F.when(F.col("parts") > 1, 1).otherwise(0)).alias("split"),
                  F.sum(F.when(F.col("parts") > 1, F.col("logs")).otherwise(0)).alias("split_logs"),
                  F.sum(F.col("parts") - 1).alias("extra_pairs"))
             .first())
    return {
        "parts_used": len(sizes),
        "max_part_logs": max(sizes),
        "balance_cap": round(n / max(sizes), 3),     # speedup cap if time ~ logs
        "skew": round(max(sizes) / (n / P), 3),       # busiest / ideal
        "templates": per_t["templates"],
        "split_templates": per_t["split"],
        "template_split_rate": round(per_t["split"] / per_t["templates"], 4),
        "split_template_log_share": round(per_t["split_logs"] / n, 4),
        "extra_template_part_pairs": int(per_t["extra_pairs"]),
    }
