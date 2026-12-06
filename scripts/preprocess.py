"""
Run Stage 1 preprocessing on Spark, one dataset at a time.

    python scripts/preprocess.py                 # all 14 systems, smallest first
    python scripts/preprocess.py Apache HDFS     # only these

Writes Parquet to data/preprocessed/<System>/ and results to
results/preprocess/:
- preprocess_<date>.csv: one row per dataset
- top_tokens_<date>.csv: the 10 most common tokens per dataset

Validation: the length histogram must equal the independent D1/D2
diagnostic's histogram after preprocessing (results/diagnostics/).
"""

from __future__ import annotations

import json
import sys
from datetime import date
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import git_commit, load_config  # noqa: E402
from pipeline.preprocess import preprocess  # noqa: E402
from pipeline.spark import get_spark  # noqa: E402

BY_SIZE = ["Proxifier", "Linux", "Apache", "Zookeeper", "Mac", "Hadoop", "OpenStack",
           "HealthApp", "HPC", "OpenSSH", "BGL", "HDFS", "Spark", "Thunderbird"]
DIAG_HIST = "results/diagnostics/length_hist_2026-12-06.csv"


def new_path(folder: Path, stem: str) -> Path:
    """Dated file name that never overwrites an earlier result."""
    p, n = folder / f"{stem}_{date.today().isoformat()}.csv", 2
    while p.exists():
        p, n = folder / f"{stem}_{date.today().isoformat()}_{n}.csv", n + 1
    return p


def main(systems: list[str]) -> int:
    cfg = load_config()
    out = cfg["paths"]["results"] / "preprocess"
    out.mkdir(parents=True, exist_ok=True)
    summary_path, tokens_path = new_path(out, "preprocess"), new_path(out, "top_tokens")
    diag = pd.read_csv(cfg["paths"]["results"].parent / DIAG_HIST)
    diag = diag[diag.kind == "pp"]
    commit = git_commit()

    spark = get_spark(cfg, "stage1-preprocess")
    rows, token_rows, all_ok = [], [], True
    for s in systems:
        r = preprocess(spark, cfg, s)
        expected = {int(k): int(v) for k, v in
                    diag[diag.dataset == s][["token_len", "logs"]].values}
        r["hist_matches_diagnostics"] = r["length_hist"] == expected
        ok = r["hist_matches_diagnostics"] and r["gt_rows"] == sum(expected.values())
        all_ok &= ok
        print(f"[{'OK ' if ok else 'BAD'}] {s:12s} rows {r['gt_rows']:>11,}  raw {r['raw_lines']:>11,}  "
              f"headers matched {r['header_matched_lines']:>11,}  content_match {r['content_match']:.6f} (ws {r['content_match_ws']:.6f})  "
              f"lengths {r['distinct_lengths']:3d}  tokens {r['distinct_tokens']:>10,}  "
              f"hist=diag {r['hist_matches_diagnostics']}  [{r['seconds_total']:.0f}s]", flush=True)
        token_rows += [{"dataset": s, "rank": i + 1, "token": t, "doc_freq": c}
                       for i, (t, c) in enumerate(r.pop("top_tokens"))]
        r["length_hist"] = json.dumps(r["length_hist"])
        r["commit"] = commit
        rows.append(r)
        # write after every dataset, so a crash keeps what is done
        pd.DataFrame(rows).to_csv(summary_path, index=False)
        pd.DataFrame(token_rows).to_csv(tokens_path, index=False)
    spark.stop()
    print(f"\n{'ALL DATASETS OK' if all_ok else 'SOME DATASETS FAILED VALIDATION'}  ->  {summary_path}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    args = sys.argv[1:] or BY_SIZE
    bad = set(args) - set(BY_SIZE)
    if bad:
        sys.exit(f"unknown systems {sorted(bad)}; choose from {BY_SIZE}")
    sys.exit(main(args))
