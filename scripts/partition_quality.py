"""
Stage 3: partition-quality report (ground truth only, no LLM).

    python scripts/partition_quality.py Apache Zookeeper --P 4 8 12

For every dataset, strategy (pipeline/partitioning.py) and worker count P:
load balance (balance_cap, skew) and how often a ground-truth template is
split across partitions (template_split_rate, extra_template_part_pairs).
Extra pairs = sum over templates of (partitions holding it - 1): an estimate
of the extra first LLM calls that private caches cost over one shared cache.

Also one reference row per dataset, `length_bucket`: every length bucket is
its own partition (no packing), i.e. LibreLog/LUNAR with one cache per bucket.

Output: results/partitioning/partition_quality_<date>.csv. Rows are appended
as they finish; rerunning skips rows that are already there (resume).
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import date
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import functions as F  # noqa: E402

from pipeline.config import git_commit, load_config  # noqa: E402
from pipeline.partitioning import METHODS, assign, load_logs, params, quality  # noqa: E402
from pipeline.spark import get_spark  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--P", type=int, nargs="+", default=[4, 8, 12])
    ap.add_argument("--methods", nargs="+", default=list(METHODS))
    ap.add_argument("--driver-memory", default=None, help="override spark.driver_memory")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    cfg = load_config()
    if args.driver_memory:
        cfg["spark"]["driver_memory"] = args.driver_memory
    out = Path(args.out) if args.out else cfg["paths"]["results"] / "partitioning" / f"partition_quality_{date.today()}.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    done = set()
    if out.exists():
        old = pd.read_csv(out)
        done = set(zip(old.dataset, old.method, old.P))
    prm = params(cfg)
    spark = get_spark(cfg, "stage3-partition-quality")

    for system in args.datasets:
        todo = [(m, P) for m in args.methods for P in args.P if (system, m, P) not in done]
        need_ref = (system, "length_bucket", -1) not in done
        if not todo and not need_ref:
            print(f"{system}: all rows done, skipping", flush=True)
            continue
        # not cached: caching every log's token list overflowed the driver heap on
        # Spark (16M logs); re-reading the Parquet per row of the report is cheap
        df = load_logs(spark, cfg, system)
        rows = []
        if need_ref:
            t = time.time()
            q = quality(df.withColumn("part", F.col("length")), P=df.select("length").distinct().count())
            rows.append({"dataset": system, "method": "length_bucket", "P": -1, **q,
                         "seconds": round(time.time() - t, 1)})
        for m, P in todo:
            t = time.time()
            pdf, info = assign(spark, cfg, system, df, m, P)
            q = quality(pdf, P)
            row = {"dataset": system, "method": m, "P": P, **q,
                   **{k: v for k, v in info.items() if k not in ("method", "P")},
                   "seconds": round(time.time() - t, 1)}
            rows.append(row)
            print(f"{system:10s} {m:12s} P={P:2d}  split {q['template_split_rate']:.3f} "
                  f"({q['split_templates']}/{q['templates']})  extra pairs {q['extra_template_part_pairs']:6d}  "
                  f"balance_cap {q['balance_cap']:.2f}  [{row['seconds']}s]", flush=True)
        new = pd.DataFrame(rows)
        new["params"] = str(prm)
        new["commit"] = git_commit()
        new.to_csv(out, mode="a", header=not out.exists(), index=False)
        if need_ref:
            r = rows[0]
            print(f"{system:10s} length_bucket (one cache per bucket): extra pairs "
                  f"{r['extra_template_part_pairs']}, split {r['template_split_rate']:.3f}", flush=True)
    spark.stop()
    print(f"results: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
