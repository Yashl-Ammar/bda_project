"""
Tune the reconciliation threshold (pipeline/reconcile.py) on serial LibreLog output.

    python scripts/tune_reconcile.py Hadoop HealthApp OpenStack Mac BGL HDFS Spark Thunderbird

Input: the real-LLM serial predictions (runs/serial/serial-seed42/<System>/3_sorted.csv,
aligned with the ground truth). For each threshold, reconciliation maps the
predicted regexes, and the standard scores are recomputed from (true template,
regex) pair counts, which is exact (pipeline/scoring.py). Also counted:
- wrong_merges: merged components whose member templates' logs belong mostly
  to different true templates (a merge that joins different events);
- merged_components, templates_after.

The tuning datasets are the 8 NOT used for the real-LLM accuracy comparison
(Apache, Zookeeper, Linux, Proxifier, OpenSSH, HPC are held out).

Selection rule, fixed before the sweep ran:
  1. highest mean FGA_norm over the tuning datasets (reconciliation exists to
     fix grouping: one event, one template);
  2. ties (within 0.001): fewer wrong merges in total, then the higher threshold.
  "off" (no reconciliation) is included; if it wins, reconciliation is reported
  as not helping.

Output: results/reconcile/reconcile_tuning_<date>.csv (one row per dataset and
threshold; resumes by skipping finished datasets).
"""

from __future__ import annotations

import argparse
import sys
import time
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import dataset_files, git_commit, load_config  # noqa: E402
from pipeline.reconcile import reconcile  # noqa: E402
from pipeline.scoring import pairs_from_sorted_csv, score_pairs  # noqa: E402

THRESHOLDS = [None, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9]   # None = off


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--serial-run", default="serial-seed42")
    args = ap.parse_args()
    cfg = load_config()
    out = cfg["paths"]["results"] / "reconcile" / f"reconcile_tuning_{date.today()}.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    done = set(pd.read_csv(out).dataset) if out.exists() else set()

    for system in args.datasets:
        if system in done:
            print(f"{system}: done, skipping", flush=True)
            continue
        t0 = time.time()
        sorted_csv = cfg["paths"]["runs"] / "serial" / args.serial_run / system / "3_sorted.csv"
        pairs = pairs_from_sorted_csv(sorted_csv, dataset_files(cfg, system)["structured"])
        # majority true template of each regex, for wrong-merge counting
        by_rx = defaultdict(Counter)
        for (g, rx), c in pairs.items():
            by_rx[rx][g] += c
        major = {rx: cnt.most_common(1)[0][0] for rx, cnt in by_rx.items()}
        rows = []
        for thr in THRESHOLDS:
            if thr is None:
                mapping, info = {rx: rx for rx in by_rx}, {"merged_components": 0}
            else:
                mapping, info = reconcile(list(by_rx), threshold=thr)
            comps = defaultdict(set)
            for rx, new in mapping.items():
                comps[new].add(rx)
            wrong = sum(1 for members in comps.values()
                        if len(members) > 1 and len({major[m] for m in members}) > 1)
            new_pairs = Counter()
            for (g, rx), c in pairs.items():
                new_pairs[(g, mapping.get(rx, rx))] += c
            s = score_pairs(dict(new_pairs))
            rows.append({"dataset": system, "threshold": "off" if thr is None else thr,
                         "templates_before": len(by_rx), "templates_after": len(comps),
                         "merged_components": info["merged_components"], "wrong_merges": wrong,
                         **{k: s[k] for k in ("GA_norm", "PA_norm", "FGA_norm", "FTA_norm",
                                              "templates_found_norm", "templates_gt")},
                         "commit": git_commit()})
            r = rows[-1]
            print(f"{system:11s} thr={r['threshold']!s:4s} templates {r['templates_before']:5d} -> "
                  f"{r['templates_after']:5d}  wrong merges {wrong:3d}  GA {r['GA_norm']:.4f} "
                  f"PA {r['PA_norm']:.4f} FGA {r['FGA_norm']:.4f} FTA {r['FTA_norm']:.4f}", flush=True)
        pd.DataFrame(rows).to_csv(out, mode="a", header=not out.exists(), index=False)
        print(f"{system}: {time.time() - t0:.0f}s", flush=True)

    res = pd.read_csv(out)
    res = res[res.dataset.isin(args.datasets)]
    g = res.groupby("threshold").agg(datasets=("dataset", "nunique"), FGA=("FGA_norm", "mean"),
                                     GA=("GA_norm", "mean"), PA=("PA_norm", "mean"),
                                     FTA=("FTA_norm", "mean"), wrong=("wrong_merges", "sum"),
                                     merged=("merged_components", "sum")).reset_index()
    g = g[g.datasets == len(args.datasets)]
    best = g.FGA.max()
    g["within_tie"] = g.FGA >= best - 0.001
    g["thr_num"] = pd.to_numeric(g.threshold, errors="coerce").fillna(2.0)   # off = most conservative
    g = g.sort_values(["within_tie", "wrong", "thr_num"], ascending=[False, True, False])
    print(g.drop(columns="thr_num").to_string(index=False))
    print(f"\nSELECTED: threshold {g.iloc[0].threshold}")
    print(f"results: {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
