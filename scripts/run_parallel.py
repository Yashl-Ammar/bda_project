"""
Stages 4-5: run LibreLog on Spark partitions (pipeline/parallel.py).

    python scripts/run_parallel.py Apache --methods length_private length_live --P 8
    python scripts/run_parallel.py Apache --methods single_private --oracle

Methods are <partitioner>_<sharing>, e.g. single_private (serial, group-
seeded), length_exact, length_private, length_live, hash_private, hash_live,
random_split_live, lsh_private, lsh_rounds, lsh_live (pipeline/parallel.py).
Any method + "_rec" (e.g. lsh_live_rec, single_private_rec) reuses that
method's predictions and adds reconciliation (pipeline/reconcile.py, no LLM).
--oracle replaces the LLM with the ground-truth stand-in (no GPU): for
testing, and for counting calls under a perfect model.

Raw outputs: runs/parallel/<run>/<System>/<method>_P<P>/ (one part-NNNN
folder per partition, predictions Parquet, run_stats.json).
Results:     results/parallel/parallel_<run>.csv, one row per finished run.

Resume: rerun the same command. Finished runs are skipped, finished
partitions are not parsed again, the others continue from their last group.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from pipeline.config import dataset_files, git_commit, load_config  # noqa: E402
from pipeline.librelog_bridge import DEFAULT_MODEL  # noqa: E402
from pipeline.parallel import (exact_predictions, group_buckets, parse_method,  # noqa: E402
                               run_exact_loop, run_partition)
from pipeline.partitioning import assign, load_logs, params  # noqa: E402
from pipeline.reconcile import reconcile  # noqa: E402
from pipeline.scoring import _lunar, regex_to_template, score, score_pairs  # noqa: E402
from pipeline.spark import get_spark  # noqa: E402
from pipeline.store import RunStore  # noqa: E402

PRED_SCHEMA = T.StructType([
    T.StructField("LineId", T.LongType(), False),
    T.StructField("part", T.IntegerType(), False),
    T.StructField("regex", T.StringType(), True),
])


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def prepare_store(cfg, run_id: str, out_dir: Path) -> None:
    """Fresh namespace for a new run; on resume drop only claims left by a crash."""
    store = RunStore(cfg, run_id)
    if not any(out_dir.glob("part-[0-9][0-9][0-9][0-9]")):
        n = store.clear()
        if n:
            log(f"cleared {n} stale Redis keys of {run_id}")
        return
    stale = [k for k in store.r.scan_iter(store.key("claim", "*"), count=1000)
             if store.r.get(k) != "done"]
    for k in stale:
        store.r.delete(k)
    if stale:
        log(f"resume: released {len(stale)} unfinished claims")


def evaluate_pandas(system: str, gt_csv: Path, pred: pd.DataFrame) -> dict:
    """Reference implementation (per-line pandas); used only to validate evaluate()."""
    correct = _lunar()[0]
    gt = pd.read_csv(gt_csv, dtype=str, keep_default_na=False)
    gt["LineId"] = gt["LineId"].astype("int64")
    m = gt.merge(pred, on="LineId", how="left")
    missing = int(m["regex"].isna().sum() + (m["regex"] == "").sum())
    m["regex"] = m["regex"].fillna("")
    m["template"] = m["regex"].map(regex_to_template)
    out = {"missing_lines": missing}
    for variant in ("norm", "raw"):
        s = score(system, m[["Content", "template"]].rename(columns={"template": "EventTemplate"}),
                  gt_csv, variant)
        for k, v in s.items():
            out[k if k == "templates_gt" else f"{k}_{variant}"] = v
    m["t_norm"] = m["template"].map(correct)
    per_event = m.groupby("EventId").agg(templates=("t_norm", "nunique"), parts=("part", "nunique"))
    out["events"] = len(per_event)
    out["conflict_events"] = int((per_event.templates > 1).sum())
    out["conflict_events_cross_part"] = int(((per_event.templates > 1) & (per_event.parts > 1)).sum())
    out["extra_templates"] = int((per_event.templates - 1).sum())
    return out


def evaluate(spark, gt_csv: Path, pred_dir: Path) -> dict:
    """Standard scores plus consistency metrics, computed from Spark aggregates.

    Spark joins predictions to the ground truth and counts (true template,
    regex) pairs and (event, regex, partition) triples; only these small
    tables reach the driver, so memory does not grow with the dataset.
    Gives the same numbers as evaluate_pandas (results/scoring/).
    """
    correct = _lunar()[0]
    gt = (spark.read.option("header", True).option("escape", '"').csv(str(gt_csv))
          .select(F.col("LineId").cast("long").alias("LineId"), "EventId", "EventTemplate")
          .fillna({"EventTemplate": ""}))
    j = (gt.join(spark.read.parquet(str(pred_dir)), "LineId", "left")
         .fillna({"regex": "", "part": -1}).cache())
    pairs = {(r[0], r[1]): r[2] for r in j.groupBy("EventTemplate", "regex").count().collect()}
    out = {"missing_lines": sum(c for (g, rx), c in pairs.items() if rx == "")}
    out.update(score_pairs(pairs))
    norm = {}
    per_event = {}
    for ev_id, rx, part in j.select("EventId", "regex", "part").distinct().collect():
        if rx not in norm:
            norm[rx] = correct(regex_to_template(rx))
        ts, ps = per_event.setdefault(ev_id, (set(), set()))
        ts.add(norm[rx])
        ps.add(part)
    j.unpersist()
    out["events"] = len(per_event)
    out["conflict_events"] = sum(1 for ts, ps in per_event.values() if len(ts) > 1)
    out["conflict_events_cross_part"] = sum(1 for ts, ps in per_event.values() if len(ts) > 1 and len(ps) > 1)
    out["extra_templates"] = sum(len(ts) - 1 for ts, ps in per_event.values())
    return out


def _assignment(spark, cfg, system, partitioner, P, out_dir: Path):
    """Partition of every log, computed once per run and saved (LineId, part).

    Reused on resume and by every round, so a run never sees two different
    assignments (LSH cluster ids depend on collect order)."""
    path = out_dir / "assignment"
    info_file = out_dir / "assignment_info.json"
    if not (path / "_SUCCESS").exists():
        df = load_logs(spark, cfg, system, with_truth=False)
        if partitioner == "single":
            pdf, info = df.withColumn("part", F.lit(0)), {}
        else:
            pdf, info = assign(spark, cfg, system, df, partitioner, P)
        info_file.write_text(json.dumps(info, default=str))   # before _SUCCESS appears
        pdf.select("LineId", "part").write.mode("overwrite").parquet(str(path))
    return spark.read.parquet(str(path)), json.loads(info_file.read_text())


def _append_row(res_file: Path, stats: dict) -> None:
    row = pd.DataFrame([stats])
    if res_file.exists():
        old = pd.read_csv(res_file)
        keep = ~((old.dataset == stats["dataset"]) & (old.method == stats["method"])
                 & (old.P == stats["P"]) & (old.oracle == stats["oracle"]))
        row = pd.concat([old[keep], row], ignore_index=True)
    row.to_csv(res_file, index=False)


def run_rec(spark, cfg, system: str, method: str, P: int, run: str, oracle: bool, res_file: Path) -> dict:
    """<base>_rec: the base method's predictions after reconciliation (no LLM)."""
    base = method[:-len("_rec")]
    base_stats = run_one(spark, cfg, system, base, P, run, oracle, res_file)
    P = base_stats["P"]
    base_dir = cfg["paths"]["runs"] / "parallel" / run / system / f"{base}_P{P}"
    out_dir = cfg["paths"]["runs"] / "parallel" / run / system / f"{method}_P{P}"
    stats_file = out_dir / "run_stats.json"
    if stats_file.exists():
        log(f"{system} {method}_P{P}: already finished, skipping")
        return json.loads(stats_file.read_text())
    out_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    preds = spark.read.parquet(str(base_dir / "predictions"))
    regexes = [r[0] for r in preds.select("regex").distinct().collect()]
    thr = float((cfg.get("partitioning") or {}).get("reconcile_jaccard_threshold") or 0.5)
    mapping, info = reconcile(regexes, threshold=thr)
    bm = spark.sparkContext.broadcast(mapping)
    remap = F.udf(lambda rx: bm.value.get(rx, rx), T.StringType())
    (preds.withColumn("regex", remap("regex")).write.mode("overwrite")
     .parquet(str(out_dir / "predictions")))
    ev = evaluate(spark, dataset_files(cfg, system)["structured"], out_dir / "predictions")
    stats = {**base_stats, **ev, "method": method,
             **{f"rec_{k}": v for k, v in info.items()},
             "rec_s": round(time.time() - t0, 1),
             "commit": git_commit(), "finished_at": datetime.now().isoformat(timespec="seconds")}
    stats_file.write_text(json.dumps(stats, indent=2, default=str))
    log(f"{system} {method}_P{P}: templates {info['templates_before']} -> {info['templates_after']} | "
        f"GA {stats['GA_norm']:.3f} PA {stats['PA_norm']:.3f} FGA {stats['FGA_norm']:.3f} "
        f"FTA {stats['FTA_norm']:.3f} | conflicts {base_stats['conflict_events']} -> {stats['conflict_events']}")
    _append_row(res_file, stats)
    return stats


def run_one(spark, cfg, system: str, method: str, P: int, run: str, oracle: bool, res_file: Path) -> dict:
    if method.endswith("_rec"):
        return run_rec(spark, cfg, system, method, P, run, oracle, res_file)
    partitioner, sharing = parse_method(method)
    if partitioner == "single":
        P = 1
    tag = f"{method}_P{P}"
    out_dir = cfg["paths"]["runs"] / "parallel" / run / system / tag
    stats_file = out_dir / "run_stats.json"
    if stats_file.exists():
        log(f"{system} {tag}: already finished, skipping")
        return json.loads(stats_file.read_text())
    out_dir.mkdir(parents=True, exist_ok=True)
    run_id = f"{run}-{system}-{tag}"
    if sharing in ("live", "rounds"):
        prepare_store(cfg, run_id, out_dir)

    log(f"=== {system} {tag} ({'oracle' if oracle else 'LLM server'}) ===")
    t0 = time.time()
    asg, info = _assignment(spark, cfg, system, partitioner, P, out_dir)
    df = load_logs(spark, cfg, system, with_truth=True, content=True).join(asg, "LineId")
    conf = {"system": system, "sharing": sharing, "oracle": oracle, "run_id": run_id,
            "out_dir": str(out_dir), "cfg": cfg, "k": cfg["librelog"]["regex_sample"],
            "seed": cfg["librelog"]["seed"], "model_path": DEFAULT_MODEL,
            "rounds": int((cfg.get("parallel") or {}).get("rounds", 4))}
    pred_path = str(out_dir / "predictions")
    if sharing == "exact":
        rdd = (df.select("part", "LineId", "Content", "EventTemplate", "length").rdd
               .map(lambda r: (r[0], (r[1], r[2], r[3], r[4]))).partitionBy(P, lambda k: k))
        tg = time.time()
        index = rdd.mapPartitionsWithIndex(lambda i, it: group_buckets(i, it, conf)).collect()
        grouping_wall = time.time() - tg
        log(f"{system} {tag}: {len(index)} groups from parallel grouping ({grouping_wall:.0f}s)")
        run_exact_loop(conf, index)
        rdd = (df.select("part", "LineId", "Content", "EventTemplate").rdd
               .map(lambda r: (r[0], (r[1], r[2], r[3]))).partitionBy(P, lambda k: k))
        out = rdd.mapPartitionsWithIndex(lambda i, it: exact_predictions(i, it, conf))
        spark.createDataFrame(out, PRED_SCHEMA).write.mode("overwrite").parquet(pred_path)
    else:
        rdd = (df.select("part", "LineId", "Content", "EventTemplate").rdd
               .map(lambda r: (r[0], (r[1], r[2], r[3]))).partitionBy(P, lambda k: k))
        if sharing == "rounds":
            for r in range(conf["rounds"] - 1):
                c = dict(conf, round=r)
                rdd.mapPartitionsWithIndex(lambda i, it, c=c: run_partition(i, it, c)).count()
                log(f"{system} {tag}: round {r + 1}/{conf['rounds']} done")
            conf = dict(conf, round=conf["rounds"] - 1)
        out = rdd.mapPartitionsWithIndex(lambda i, it: run_partition(i, it, conf))
        spark.createDataFrame(out, PRED_SCHEMA).write.mode("overwrite").parquet(pred_path)
    wall = time.time() - t0

    parts = [json.loads(p.read_text()) for p in sorted(out_dir.glob("part-[0-9][0-9][0-9][0-9]/done.json"))]
    ev = evaluate(spark, dataset_files(cfg, system)["structured"], out_dir / "predictions")
    s = lambda k: sum(p[k] for p in parts)  # noqa: E731
    stats = {
        "dataset": system, "method": method, "P": P, "oracle": oracle,
        "llm_calls_first": s("llm_calls_first"), "llm_calls_retry": s("llm_calls_retry"),
        "oom_fallbacks": s("oom_fallbacks"), "oracle_misses": s("oracle_misses"),
        **ev,
        "groups": s("groups"), "parts_nonempty": len(parts),
        "templates_published": s("templates_published"), "templates_pulled": s("templates_pulled"),
        "claims_won": s("claims_won"), "claims_waited": s("claims_waited"),
        "claim_wait_s": round(s("claim_wait_s"), 1),
        "wall_s": round(wall, 1),
        "slowest_part_s": round(max(p["grouping_s"] + p["loop_s"] for p in parts), 1),
        "grouping_wall_s": round(grouping_wall, 1) if sharing == "exact" else "",
        "grouping_s_sum": round(s("grouping_s"), 1),
        "llm_parsing_s_sum": round(s("llm_parsing_s"), 1),
        # rounds reload each partition's checkpoint once per later round: not a crash
        "resumes": max(0, max(p["resumes"] for p in parts)
                       - (conf["rounds"] - 1 if sharing == "rounds" else 0)),
        **{f"part_{k}": v for k, v in info.items() if k not in ("method", "P")},
        "params": str(params(cfg)) if partitioner in ("lsh", "random_split") else "",
        "rounds": conf["rounds"] if sharing == "rounds" else "",
        "commit": git_commit(), "finished_at": datetime.now().isoformat(timespec="seconds"),
    }
    stats_file.write_text(json.dumps(stats, indent=2, default=str))
    log(f"{system} {tag}: calls {stats['llm_calls_first']} + {stats['llm_calls_retry']} | "
        f"GA {stats['GA_norm']:.3f} PA {stats['PA_norm']:.3f} FGA {stats['FGA_norm']:.3f} "
        f"FTA {stats['FTA_norm']:.3f} | conflicts {stats['conflict_events']} "
        f"(cross-part {stats['conflict_events_cross_part']}) | claims waited {stats['claims_waited']} | {wall:.0f}s")
    _append_row(res_file, stats)
    return stats


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--methods", nargs="+", required=True)
    ap.add_argument("--P", type=int, nargs="+", default=[8])
    ap.add_argument("--run", default=None, help="run name (default: oracle-<date> or llm-<date>)")
    ap.add_argument("--oracle", action="store_true")
    ap.add_argument("--driver-memory", default=None)
    ap.add_argument("--cores", type=int, default=None, help="Spark local cores (concurrent partitions)")
    args = ap.parse_args()

    cfg = load_config()
    if args.driver_memory:
        cfg["spark"]["driver_memory"] = args.driver_memory
    if args.cores:
        cfg["spark"]["master"] = f"local[{args.cores}]"
    run = args.run or f"{'oracle' if args.oracle else 'llm'}-{datetime.now():%Y-%m-%d}"
    res_dir = cfg["paths"]["results"] / "parallel"
    res_dir.mkdir(parents=True, exist_ok=True)
    res_file = res_dir / f"parallel_{run}.csv"
    spark = get_spark(cfg, f"parallel-{run}", preload_librelog=False)  # see pipeline/spark_daemon.py; enable once measured
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "false")  # pyarrow needs NumPy 2
    for system in args.datasets:
        for method in args.methods:
            Ps = [1] if parse_method(method.removesuffix("_rec"))[0] == "single" else args.P
            for P in Ps:
                run_one(spark, cfg, system, method, P, run, args.oracle, res_file)
    spark.stop()
    log(f"results: {res_file}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
