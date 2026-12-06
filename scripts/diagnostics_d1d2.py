"""
Ground-truth diagnostics D1/D2 on token lengths. No LLM is involved.

Same definitions as the LibreLog reproduction's scripts/diagnostics.py, so the
numbers are comparable, but it reads the CSV in chunks across several
processes, so the 16M-line datasets fit in 12 GB of RAM.

D1: templates whose logs span more than one token length, and the share of
    logs those templates cover. It shows how many cache hits length
    partitioning would lose.
D2: the largest length bucket's share of logs, and the speedup cap for
    length-only partitioning = total logs / largest bucket.

Token length = len(Content.split()). The "_pp" columns repeat D1/D2 after
LibreLog's per-dataset preprocessing regexes (each match replaced by "<*>",
then strip().split()), which is what LibreLog's grouping tree keys on.

The Amdahl bound (total time / LLM time) uses LibreLog's Table II (A100), so
the length cap can be compared with the best speedup possible while LLM calls
stay serial. On our slower GPU the bound is lower (docs/PLAN.md §2).

    python scripts/diagnostics_d1d2.py                 # all 14 systems
    python scripts/diagnostics_d1d2.py HDFS Spark      # only these
"""

from __future__ import annotations

import ast
import json
import sys
import time
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from datetime import date
from pathlib import Path

import pandas as pd
import regex as re  # same module as LibreLog's grouping.py

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data" / "loghub2"
OUT = ROOT / "results" / "diagnostics"
EVALUATOR = Path.home() / "librelog-repro" / "parser" / "evaluator.py"  # read only
ALL = ["Apache", "BGL", "HDFS", "HPC", "Hadoop", "HealthApp", "Linux", "Mac",
       "OpenSSH", "OpenStack", "Proxifier", "Spark", "Thunderbird", "Zookeeper"]
CHUNK = 500_000
WORKERS = 6  # leave cores free; WSL has 12

# LibreLog paper, Table II (A100): total parsing time and LLM query time, seconds.
TABLE2 = {
    "HDFS": (1252.62, 273.67), "Hadoop": (285.76, 268.81), "Spark": (1752.40, 631.66),
    "Zookeeper": (52.23, 47.06), "BGL": (1244.64, 857.82), "HPC": (539.76, 510.97),
    "Thunderbird": (8659.29, 5343.56), "Linux": (216.03, 213.42),
    "HealthApp": (103.33, 85.25), "Apache": (18.92, 15.19), "Proxifier": (871.52, 868.99),
    "OpenSSH": (89.37, 36.94), "OpenStack": (377.64, 330.66), "Mac": (5935.77, 5922.19),
}


def load_regexes() -> dict[str, list[str]]:
    """Read benchmark_settings from LibreLog's evaluator.py without importing it."""
    for node in ast.parse(EVALUATOR.read_text()).body:
        if isinstance(node, ast.Assign) and any(
                getattr(t, "id", None) == "benchmark_settings" for t in node.targets):
            return {k: v["regex"] for k, v in ast.literal_eval(node.value).items()}
    raise RuntimeError("benchmark_settings not found")


def count_chunk(contents: list[str], events: list[str], rex: list[str]):
    """Counters of (EventId, token length), raw and after preprocessing."""
    compiled = [re.compile(r) for r in rex]
    raw, pp = Counter(), Counter()
    for line, ev in zip(contents, events):
        raw[(ev, len(line.split()))] += 1
        for c in compiled:
            line = c.sub("<*>", line)
        pp[(ev, len(line.strip().split()))] += 1
    return raw, pp


def stats(counts: Counter, n: int) -> dict:
    lens_per_tpl: dict[str, set] = {}
    hist: Counter = Counter()
    for (ev, ln), c in counts.items():
        lens_per_tpl.setdefault(ev, set()).add(ln)
        hist[ln] += c
    multi = {ev for ev, s in lens_per_tpl.items() if len(s) > 1}
    logs_multi = sum(c for (ev, _), c in counts.items() if ev in multi)
    largest_len, largest = max(hist.items(), key=lambda kv: (kv[1], -kv[0]))
    return {
        "templates": len(lens_per_tpl),
        "templates_multi_len": len(multi),
        "pct_templates_multi_len": round(100 * len(multi) / len(lens_per_tpl), 2),
        "logs_in_multi_len_templates": logs_multi,
        "pct_logs_in_multi_len_templates": round(100 * logs_multi / n, 2),
        "distinct_lengths": len(hist),
        "largest_bucket_len": largest_len,
        "largest_bucket_logs": largest,
        "largest_bucket_share": round(largest / n, 4),
        "speedup_cap": round(n / largest, 2),
    }, hist


def run(system: str, rex: list[str], pool: ProcessPoolExecutor) -> tuple[dict, list[dict]]:
    path = DATA / system / f"{system}_full.log_structured.csv"
    raw, pp, n, pending = Counter(), Counter(), 0, []

    def collect(f):
        r, p = f.result()
        raw.update(r)
        pp.update(p)

    reader = pd.read_csv(path, dtype=str, usecols=["Content", "EventId"],
                         keep_default_na=False, chunksize=CHUNK)
    for chunk in reader:
        n += len(chunk)
        pending.append(pool.submit(count_chunk, chunk["Content"].tolist(),
                                   chunk["EventId"].tolist(), rex))
        while len(pending) >= 2 * WORKERS:  # bounded queue: keeps memory flat
            collect(pending.pop(0))
    for f in pending:
        collect(f)

    s_raw, h_raw = stats(raw, n)
    s_pp, h_pp = stats(pp, n)
    total, llm = TABLE2[system]
    row = {"dataset": system, "logs": n, **s_raw,
           **{f"{k}_pp": v for k, v in s_pp.items() if k != "templates"},
           "paper_total_s": total, "paper_llm_s": llm,
           "amdahl_bound_a100": round(total / llm, 2),
           "len_hist": json.dumps({int(k): int(v) for k, v in sorted(h_raw.items())})}
    hist_rows = [{"dataset": system, "kind": kind, "token_len": int(k), "logs": int(v)}
                 for kind, h in (("raw", h_raw), ("pp", h_pp)) for k, v in sorted(h.items())]
    return row, hist_rows


def main(systems: list[str]) -> None:
    regexes = load_regexes()
    OUT.mkdir(parents=True, exist_ok=True)
    rows, hist_rows = [], []
    with ProcessPoolExecutor(WORKERS) as pool:
        for s in systems:
            t0 = time.time()
            row, h = run(s, regexes[s], pool)
            rows.append(row)
            hist_rows += h
            print(f"{s:12s} {row['logs']:>11,} logs  D1 {row['pct_logs_in_multi_len_templates']:5.2f}% "
                  f"(pp {row['pct_logs_in_multi_len_templates_pp']:5.2f}%)  "
                  f"largest bucket {row['largest_bucket_share']:.1%} -> cap {row['speedup_cap']:.2f}x "
                  f"(pp {row['speedup_cap_pp']:.2f}x)  Amdahl A100 {row['amdahl_bound_a100']:.2f}x  "
                  f"[{time.time() - t0:.0f}s]", flush=True)
    tag = date.today().isoformat()
    suffix = "" if systems == ALL else "_" + "-".join(systems)
    pd.DataFrame(rows).to_csv(OUT / f"d1_d2{suffix}_{tag}.csv", index=False)
    pd.DataFrame(hist_rows).to_csv(OUT / f"length_hist{suffix}_{tag}.csv", index=False)
    print(f"\nwrote {OUT}/d1_d2{suffix}_{tag}.csv and length_hist{suffix}_{tag}.csv")


if __name__ == "__main__":
    args = sys.argv[1:] or ALL
    unknown = set(args) - set(ALL)
    if unknown:
        sys.exit(f"unknown systems {sorted(unknown)}; choose from {ALL}")
    main(args)
