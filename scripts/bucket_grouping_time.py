"""
Stage 3: measured grouping time per length bucket (no LLM).

    python scripts/bucket_grouping_time.py HDFS Spark --P 4 8 12

LibreLog's grouping tree (~/librelog-repro/parser/grouping.py, read only)
splits logs by token length first, so grouping each length bucket on its own
gives exactly the serial groups. This script times the tree on every length
bucket of a dataset, one bucket at a time (logs in LineId order, as in
serial), to replace the "grouping time is proportional to line count"
assumption of results/diagnostics/speedup_model_2026-12-06.csv with
measurements.

Outputs (results/partitioning/):
- bucket_grouping_time_<date>.csv: one row per (dataset, length): logs,
  groups, seconds. Rows are appended per dataset; rerunning skips finished
  datasets (resume).
- grouping_speedup_model_<date>.csv: per dataset and P, with N = summed
  grouping time and L = LLM time measured in our serial run:
    length_makespan = LPT packing of whole-bucket times onto P workers
    split_makespan  = N / P (ideal splitting, the best LSH + salting can do)
    gain_grouping   = length_makespan / split_makespan
    speedup_length_seq / speedup_split_seq = (L + N) / (L + makespan)
      (one GPU, LLM calls serialized and not overlapping grouping)
    gain_seq        = speedup_split_seq / speedup_length_seq
"""

from __future__ import annotations

import argparse
import heapq
import sys
import time
from datetime import date
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import functions as F  # noqa: E402

from pipeline.config import git_commit, load_config  # noqa: E402
from pipeline.spark import get_spark  # noqa: E402

SERIAL_CSV = "serial/serial_serial-seed42.csv"


def lpt_makespan(times: list, P: int) -> float:
    heap = [0.0] * P
    for t in sorted(times, reverse=True):
        heapq.heappush(heap, heapq.heappop(heap) + t)
    return max(heap)


def model(times: pd.DataFrame, serial: pd.DataFrame, Ps: list) -> pd.DataFrame:
    rows = []
    for system, g in times.groupby("dataset"):
        N = g.seconds.sum()
        s = serial[serial.dataset == system]
        L = float(s.llm_parsing_time_s.iloc[0]) if len(s) else float("nan")
        for P in Ps:
            mk_len = lpt_makespan(list(g.seconds), P)
            mk_split = N / P
            sp_len = (L + N) / (L + mk_len)
            sp_split = (L + N) / (L + mk_split)
            rows.append({
                "dataset": system, "P": P, "buckets": len(g), "logs": int(g.logs.sum()),
                "grouping_s_total": round(N, 1), "largest_bucket_s": round(g.seconds.max(), 1),
                "largest_bucket_logs_share": round(g.logs.max() / g.logs.sum(), 4),
                "largest_bucket_time_share": round(g.seconds.max() / N, 4) if N else 0,
                "serial_llm_s": round(L, 1),
                "length_makespan_s": round(mk_len, 1), "split_makespan_s": round(mk_split, 1),
                "gain_grouping": round(mk_len / mk_split, 3) if mk_split else 1.0,
                "speedup_length_seq": round(sp_len, 3), "speedup_split_seq": round(sp_split, 3),
                "gain_seq": round(sp_split / sp_len, 3),
            })
    return pd.DataFrame(rows)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--P", type=int, nargs="+", default=[4, 8, 12])
    ap.add_argument("--tag", default=str(date.today()))
    args = ap.parse_args()

    cfg = load_config()
    res = cfg["paths"]["results"] / "partitioning"
    res.mkdir(parents=True, exist_ok=True)
    out = res / f"bucket_grouping_time_{args.tag}.csv"
    done = set(pd.read_csv(out).dataset) if out.exists() else set()

    from pipeline.librelog_bridge import import_librelog
    ev = import_librelog()
    spark = get_spark(cfg, "stage3-bucket-grouping-time")
    for system in args.datasets:
        if system in done:
            print(f"{system}: done, skipping", flush=True)
            continue
        setting = ev.benchmark_settings[system]
        logs = spark.read.parquet(str(cfg["paths"]["preprocessed"] / system / "logs"))
        sizes = sorted(((r["length"], r["count"]) for r in logs.groupBy("length").count().collect()),
                       key=lambda x: -x[1])
        rows = []
        t_all = time.time()
        for L, n in sizes:
            # stream unsorted and sort here: a Spark orderBy of a 4M-row bucket
            # overflowed the 4 GB driver heap (local mode) on Spark/Thunderbird
            bucket = [(r[0], r[1]) for r in logs.filter(F.col("length") == L)
                      .select("LineId", "Content").toLocalIterator()]
            bucket.sort()
            contents = [c for _, c in bucket]
            del bucket
            tree = ev.grouping.LogParser(rex=setting["regex"], depth=setting["depth"], st=setting["st"])
            t = time.time()
            grouped = tree.parse(contents)
            dt = time.time() - t
            groups = len({row[1] for row in grouped})
            del grouped, contents, tree
            rows.append({"dataset": system, "length": L, "logs": n, "groups": groups,
                         "seconds": round(dt, 3)})
        tot = sum(r["seconds"] for r in rows)
        print(f"{system:11s} {len(rows):3d} buckets  grouping {tot:8.1f}s  "
              f"largest bucket {rows[0]['seconds']:.1f}s ({rows[0]['logs']:,} logs)  "
              f"[{time.time() - t_all:.0f}s wall]", flush=True)
        df = pd.DataFrame(rows)
        df["commit"] = git_commit()
        df.to_csv(out, mode="a", header=not out.exists(), index=False)
    spark.stop()

    times = pd.read_csv(out)
    serial = pd.read_csv(res.parent / SERIAL_CSV)
    m = model(times, serial, args.P)
    mout = res / f"grouping_speedup_model_{args.tag}.csv"
    m.to_csv(mout, index=False)
    print(m.to_string(index=False))
    print(f"results: {out}, {mout}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
