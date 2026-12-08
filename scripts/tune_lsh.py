"""
Stage 3: tune the LSH partitioning parameters (ground truth only, no LLM).

    python scripts/tune_lsh.py BGL HDFS --P 8

Runs the `lsh` strategy (pipeline/partitioning.py) for every combination of
lsh_threshold x lsh_token_min_frac (lsh_num_perm and salt_factor fixed) and
records partition quality. `random_split` (salting without LSH) is recorded
once per dataset as the reference for balance.

Selection rule, fixed before any tuning result was seen (results/partitioning/NOTES.md):
  1. keep configurations whose skew (busiest / ideal partition) is at most
     1.25 on every tuning dataset (balance_cap >= P / 1.25);
  2. among those, pick the lowest total extra_template_part_pairs over the
     tuning datasets (fewest extra first LLM calls under private caches);
  3. ties: fewer distinct token sets in total (cheaper driver-side LSH),
     then the higher threshold.
The winner is printed, and written to configs/default.yaml by hand.

Output: results/partitioning/lsh_tuning_<date>.csv. Rows are appended as they
finish; rerunning skips rows that are already there (resume).
"""

from __future__ import annotations

import argparse
import copy
import sys
import time
from datetime import date
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark import StorageLevel  # noqa: E402

from pipeline.config import git_commit, load_config  # noqa: E402
from pipeline.partitioning import assign, load_logs, params, quality  # noqa: E402
from pipeline.spark import get_spark  # noqa: E402

THRESHOLDS = [0.3, 0.5, 0.7, 0.9]
MIN_FRACS = [1e-5, 1e-4, 1e-3, 1e-2]
MAX_SKEW = 1.25
COLUMNS = ["dataset", "method", "P", "lsh_threshold", "lsh_token_min_frac", "lsh_num_perm", "salt_factor",
           "parts_used", "max_part_logs", "balance_cap", "skew", "templates", "split_templates",
           "template_split_rate", "split_template_log_share", "extra_template_part_pairs",
           "n_logs", "target", "large_buckets", "token_min_df", "frequent_tokens", "distinct_sets",
           "units", "lsh_clusters", "salted_clusters", "error", "seconds", "commit"]


def select(df: pd.DataFrame, datasets: list) -> pd.DataFrame:
    """Apply the selection rule; returns the ranked candidate table."""
    lsh = df[(df.method == "lsh") & df.dataset.isin(datasets) & (df.error.fillna("") == "")]
    g = lsh.groupby(["lsh_threshold", "lsh_token_min_frac"]).agg(
        datasets=("dataset", "nunique"), max_skew=("skew", "max"),
        extra_pairs=("extra_template_part_pairs", "sum"),
        split_rate_mean=("template_split_rate", "mean"),
        distinct_sets=("distinct_sets", "sum")).reset_index()
    g = g[g.datasets == len(datasets)]
    g["eligible"] = g.max_skew <= MAX_SKEW
    return g.sort_values(["eligible", "extra_pairs", "distinct_sets", "lsh_threshold"],
                         ascending=[False, True, True, False])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--P", type=int, default=8)
    ap.add_argument("--driver-memory", default=None)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    cfg = load_config()
    if args.driver_memory:
        cfg["spark"]["driver_memory"] = args.driver_memory
    out = Path(args.out) if args.out else cfg["paths"]["results"] / "partitioning" / f"lsh_tuning_{date.today()}.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    done = set()
    if out.exists():
        old = pd.read_csv(out)
        done = {(r.dataset, r.method, r.P, r.lsh_threshold, r.lsh_token_min_frac) for r in old.itertuples()}
    spark = get_spark(cfg, "stage3-lsh-tuning")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "false")
    P = args.P
    base = params(cfg)

    for system in args.datasets:
        todo = [("random_split", base["lsh_threshold"], base["lsh_token_min_frac"])]
        todo += [("lsh", t, f) for t in THRESHOLDS for f in MIN_FRACS]
        todo = [x for x in todo if (system, x[0], P, x[1], x[2]) not in done]
        if not todo:
            print(f"{system}: all rows done, skipping", flush=True)
            continue
        df = load_logs(spark, cfg, system).persist(StorageLevel.MEMORY_AND_DISK)
        for method, thr, frac in todo:
            c = copy.deepcopy(cfg)
            c["partitioning"].update(lsh_threshold=thr, lsh_token_min_frac=frac)
            t = time.time()
            row = {"dataset": system, "method": method, "P": P,
                   "lsh_threshold": thr, "lsh_token_min_frac": frac,
                   "lsh_num_perm": base["lsh_num_perm"], "salt_factor": base["salt_factor"]}
            try:
                pdf, info = assign(spark, c, system, df, method, P)
                q = quality(pdf, P)
                row.update(q, **{k: v for k, v in info.items() if k not in ("method", "P")}, error="")
                msg = (f"split {q['template_split_rate']:.3f} extra pairs {q['extra_template_part_pairs']:5d} "
                       f"skew {q['skew']:.2f} sets {info.get('distinct_sets', '-')}")
            except Exception as e:      # e.g. too many distinct token sets for the driver
                row["error"] = repr(e)[:300]
                msg = f"ERROR {row['error']}"
            row["seconds"] = round(time.time() - t, 1)
            row["commit"] = git_commit()
            print(f"{system:11s} {method:12s} thr={thr:.1f} frac={frac:.0e}  {msg}  [{row['seconds']}s]", flush=True)
            pd.DataFrame([row]).reindex(columns=COLUMNS).to_csv(out, mode="a", header=not out.exists(), index=False)
        df.unpersist()
    spark.stop()

    res = pd.read_csv(out)
    ranked = select(res, args.datasets)
    print("\nRanking (selection rule in the docstring):")
    print(ranked.to_string(index=False))
    if len(ranked) and ranked.iloc[0].eligible:
        w = ranked.iloc[0]
        print(f"\nSELECTED: lsh_threshold={w.lsh_threshold} lsh_token_min_frac={w.lsh_token_min_frac:g}")
    else:
        print("\nNo configuration meets the skew limit.")
    print(f"results: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
