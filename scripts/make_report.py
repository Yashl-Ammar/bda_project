"""
Stage 7: collect every result into the report's tables and figures.

    python scripts/make_report.py                 # -> results/report/<YYYY-mm-dd_HHMM>/

Reads only committed results (results/*/), never raw runs, so the report can
be rebuilt from the repository alone. Missing inputs (experiments not run yet)
are skipped with a note in the output's README. Every run writes a new
timestamped folder; nothing is overwritten.

Tables (Markdown + CSV):
  T1 serial baseline              results/serial/serial_serial-seed42.csv
  T2 partition quality (P = 8)    results/partitioning/partition_quality_*.csv
  T3 LLM calls by method          results/parallel/parallel_<run>.csv (oracle and real LLM)
  T4 accuracy by method           results/parallel/parallel_llm-main.csv
  T5 template consistency         same files: conflict events, extra templates, before/after _rec
  T6 reconciliation on serial     results/reconcile/reconcile_tuning_*.csv
  T7 grouping-time speedup model  results/partitioning/grouping_speedup_model_*.csv
  T8 run-to-run stability         results/parallel/parallel_<oracle run>-r*.csv (repeats)
Figures (PNG): F1 first-call ratio to the serial reference; F2 calls vs worker
count; F3 template split rate by partitioner; F4 GA before/after reconciliation.
"""

from __future__ import annotations

import argparse
import glob
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
RES = ROOT / "results"

DATASETS = ["Apache", "Zookeeper", "Linux", "Proxifier", "OpenSSH", "HPC", "Hadoop", "HealthApp",
            "OpenStack", "Mac", "BGL", "HDFS", "Spark", "Thunderbird"]
# Reference palette (dataviz skill, light mode). Colour follows the entity, never its rank.
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
COLOR = {
    "length_private": "#257de0", "length_live": "#f47230",
    "hash_private": "#00b894", "hash_live": "#f2a600",
    "lsh_private": "#ee7fac", "lsh_live": "#6a4ce2",
    "random_split_live": "#008a17", "lsh_rounds": "#ec4647",
    "hash": "#00b894", "length": "#257de0", "random_split": "#008a17", "lsh": "#6a4ce2",
    "before": "#9c9c9c", "after": "#257de0",
}
HEADLINE = ["single_private", "length_exact", "length_private", "length_live", "hash_private", "hash_live",
            "random_split_live", "lsh_private", "lsh_rounds", "lsh_live"]


def latest(pattern: str) -> Path | None:
    files = sorted(glob.glob(str(RES / pattern)))
    return Path(files[-1]) if files else None


def order(df: pd.DataFrame, col: str = "dataset") -> pd.DataFrame:
    return df.assign(_o=df[col].map({d: i for i, d in enumerate(DATASETS)})).sort_values("_o").drop(columns="_o")


def pct(x) -> str:
    return "" if pd.isna(x) else f"{100 * x:.1f}"


def to_markdown(df: pd.DataFrame) -> str:
    cells = [[str(c) for c in df.columns]] + [["" if pd.isna(v) else str(v) for v in row] for row in df.values]
    lines = ["| " + " | ".join(r) + " |" for r in cells]
    lines.insert(1, "|" + "|".join("---" for _ in df.columns) + "|")
    return "\n".join(lines)


def write_table(out: Path, name: str, df: pd.DataFrame, title: str, note: str = "") -> str:
    df.to_csv(out / f"{name}.csv", index=False)
    md = f"### {title}\n\n" + to_markdown(df) + ("\n\n" + note if note else "") + "\n"
    (out / f"{name}.md").write_text(md)
    return md


def style(ax, title: str, ylabel: str):
    ax.set_title(title, loc="left", fontsize=11, color=INK, pad=10)
    ax.set_ylabel(ylabel, color=INK2, fontsize=9)
    for s in ("top", "right", "left"):
        ax.spines[s].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(colors=INK2, labelsize=8, length=0)
    ax.yaxis.grid(True, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def grouped_bars(ax, cats, series: dict, width=0.8):
    """series: {name: list of values aligned with cats}. 2px gaps between bars."""
    import numpy as np
    n = len(series)
    w = width / max(n, 1)
    x = np.arange(len(cats))
    for i, (name, vals) in enumerate(series.items()):
        ax.bar(x - width / 2 + w * (i + 0.5), vals, w * 0.92, color=COLOR.get(name, INK2), label=name,
               linewidth=0)
    ax.set_xticks(x, cats, rotation=0)


# --------------------------------------------------------------------------

def t1_serial(out, notes):
    f = RES / "serial" / "serial_serial-seed42.csv"
    if not f.exists():
        notes.append("T1: serial results missing")
        return ""
    d = order(pd.read_csv(f))
    t = pd.DataFrame({
        "Dataset": d.dataset, "Logs": d.logs.map("{:,}".format), "Groups": d.groups,
        "LLM calls (first + retry)": [f"{a:,} + {b:,}" for a, b in zip(d.llm_calls_first, d.llm_calls_retry)],
        "GA": d.GA_norm.map(pct), "PA": d.PA_norm.map(pct), "FGA": d.FGA_norm.map(pct), "FTA": d.FTA_norm.map(pct),
        "Time (s)": d.total_time_s.round(0).astype(int)})
    return write_table(out, "T1_serial", t, "T1. Serial LibreLog baseline (standard evaluator, norm variant)")


def t2_partition(out, notes):
    import matplotlib.pyplot as plt
    f = latest("partitioning/partition_quality_2*.csv")
    if f is None:
        notes.append("T2/F3: partition quality missing")
        return ""
    d = pd.read_csv(f)
    d = d[d.P == 8]
    piv = lambda col: d.pivot_table(index="dataset", columns="method", values=col, aggfunc="first")  # noqa: E731
    sr, ep, bc = piv("template_split_rate"), piv("extra_template_part_pairs"), piv("balance_cap")
    rows = []
    for ds in [x for x in DATASETS if x in sr.index]:
        r = {"Dataset": ds}
        for m in ("hash", "random_split", "length", "lsh"):
            if m in sr.columns:
                r[f"{m} split %"] = pct(sr.loc[ds, m])
                r[f"{m} extra pairs"] = int(ep.loc[ds, m])
                r[f"{m} balance"] = f"{bc.loc[ds, m]:.2f}"
        rows.append(r)
    missing = [x for x in DATASETS if x not in sr.index]
    if missing:
        notes.append(f"T2: partition quality not yet computed for {', '.join(missing)}")
    md = write_table(out, "T2_partition_quality", pd.DataFrame(rows),
                     "T2. Partition quality at P = 8 (ground truth, no LLM)",
                     "split % = share of true templates whose logs land in more than one partition; "
                     "extra pairs = Σ(partitions per template − 1), the extra first calls private caches can cost; "
                     f"balance = logs ÷ busiest partition (ideal 8). Source: {f.relative_to(ROOT)}.")
    # F3
    cats = [x for x in DATASETS if x in sr.index]
    fig, ax = plt.subplots(figsize=(10, 3.6), dpi=150)
    grouped_bars(ax, cats, {m: [100 * sr.loc[c, m] for c in cats] for m in ("hash", "random_split", "length", "lsh")
                            if m in sr.columns})
    style(ax, "Share of true templates split across partitions (P = 8)", "templates split (%)")
    ax.legend(frameon=False, fontsize=8, ncol=4, loc="upper left", bbox_to_anchor=(0, -0.12))
    fig.tight_layout()
    fig.savefig(out / "F3_template_split_rate.png")
    plt.close(fig)
    return md


def load_parallel(run: str) -> pd.DataFrame | None:
    f = RES / "parallel" / f"parallel_{run}.csv"
    return pd.read_csv(f) if f.exists() else None


def t3_calls(out, notes, runs):
    import matplotlib.pyplot as plt
    md = ""
    for run, label in runs:
        d = load_parallel(run)
        if d is None:
            notes.append(f"T3: no results for run {run}")
            continue
        d8 = d[(d.P == 8) | (d.method == "single_private")]
        d8 = d8[~d8.method.str.endswith("_rec")]
        piv = d8.pivot_table(index="dataset", columns="method", values="llm_calls_first", aggfunc="first")
        pivr = d8.pivot_table(index="dataset", columns="method", values="llm_calls_retry", aggfunc="first")
        cols = [m for m in HEADLINE if m in piv.columns]
        rows = []
        for ds in [x for x in DATASETS if x in piv.index]:
            r = {"Dataset": ds}
            for m in cols:
                v, w = piv.loc[ds, m], pivr.loc[ds, m]
                r[m] = "" if pd.isna(v) else f"{int(v):,} + {int(w):,}"
            rows.append(r)
        md += write_table(out, f"T3_calls_{run}", pd.DataFrame(rows),
                          f"T3. LLM calls (first + retry) by method, P = 8 — {label}",
                          f"Source: results/parallel/parallel_{run}.csv.")
        # F1: first calls relative to the serial reference, one axis. The reference is single_private;
        # where it did not fit in memory (HDFS, Spark, Thunderbird oracle) serial LibreLog's first calls.
        ref1 = piv["single_private"].copy() if "single_private" in piv.columns else pd.Series(dtype=float)
        sf = RES / "serial" / "serial_serial-seed42.csv"
        if sf.exists():
            ser = pd.read_csv(sf).drop_duplicates("dataset", keep="last").set_index("dataset").llm_calls_first
            for ds in piv.index:
                if pd.isna(ref1.get(ds)) and ds in ser.index:
                    ref1.loc[ds] = ser[ds]
                    notes.append(f"F1 ({run}): {ds} uses serial LibreLog's first calls (real LLM) as the "
                                 f"reference, since single_private is missing there")
        if len(ref1):
            fm = [m for m in ("length_private", "length_live", "hash_private", "hash_live") if m in piv.columns]
            cats = [x for x in DATASETS if x in piv.index and not pd.isna(ref1.get(x))
                    and all(not pd.isna(piv.loc[x, m]) for m in fm)]
            if fm and cats:
                fig, ax = plt.subplots(figsize=(10, 3.6), dpi=150)
                grouped_bars(ax, cats, {m: [piv.loc[c, m] / ref1[c] for c in cats] for m in fm})
                ax.axhline(1.0, color=INK2, linewidth=1, linestyle=(0, (3, 3)))
                ax.text(-0.45, 1.02, "serial reference = 1", color=INK2, fontsize=8, ha="left", va="bottom")
                style(ax, f"First LLM calls relative to the serial reference (P = 8, {label})",
                      "first calls ÷ serial reference")
                ax.legend(frameon=False, fontsize=8, ncol=4, loc="upper left", bbox_to_anchor=(0, -0.12))
                fig.tight_layout()
                fig.savefig(out / f"F1_call_ratio_{run}.png")
                plt.close(fig)
        # F2: calls vs P (sweep), pooled over datasets present at every P
        sweep = d[~d.method.str.endswith("_rec") & (d.method != "single_private")]
        if sweep.P.nunique() > 1:
            fams = [f for f in ("length", "hash", "lsh") if f"{f}_private" in sweep.method.unique()]
            fig, axes = plt.subplots(1, len(fams), figsize=(3.4 * len(fams), 3.2), dpi=150, sharey=True)
            axes = axes if len(fams) > 1 else [axes]
            ref = piv["single_private"] if "single_private" in piv.columns else None
            # only datasets that have every P for every plotted method, so each point averages the same set
            ps = sorted(sweep.P.unique())
            want = [f"{f}_{k}" for f in fams for k in ("private", "live")]
            full = [ds for ds in sweep.dataset.unique()
                    if all(set(ps) <= set(sweep[(sweep.dataset == ds) & (sweep.method == m)].P) for m in want)]
            notes.append(f"F2 ({run}): averaged over {len(full)} datasets with every P: {', '.join(sorted(full))}")
            for ax, fam in zip(axes, fams):
                for m in (f"{fam}_private", f"{fam}_live"):
                    s = sweep[(sweep.method == m) & sweep.dataset.isin(full)]
                    if ref is not None:
                        s = s[s.dataset.isin(ref.dropna().index)]
                        s = s.assign(r=s.llm_calls_first / s.dataset.map(ref))
                        g = s.groupby("P").r.mean()
                        ax.plot(g.index, g.values, color=COLOR[m], linewidth=2, marker="o", markersize=4, label=m)
                ax.axhline(1.0, color=INK2, linewidth=1, linestyle=(0, (3, 3)))
                style(ax, fam, "mean first-call ratio" if ax is axes[0] else "")
                ax.set_xlabel("workers (P)", color=INK2, fontsize=9)
                ax.legend(frameon=False, fontsize=7)
            fig.suptitle(f"First calls ÷ serial reference vs worker count ({label})", x=0.01, ha="left",
                         fontsize=11, color=INK)
            fig.tight_layout()
            fig.savefig(out / f"F2_calls_vs_P_{run}.png")
            plt.close(fig)
    return md


def t4_accuracy(out, notes, run):
    d = load_parallel(run)
    if d is None:
        notes.append(f"T4: no real-LLM results ({run})")
        return ""
    d = d[(d.P == 8) | d.method.str.startswith("single_private")]
    rows = []
    for _, r in order(d).iterrows():
        rows.append({"Dataset": r.dataset, "Method": r.method, "GA": pct(r.GA_norm), "PA": pct(r.PA_norm),
                     "FGA": pct(r.FGA_norm), "FTA": pct(r.FTA_norm),
                     "calls": f"{int(r.llm_calls_first)} + {int(r.llm_calls_retry)}"})
    return write_table(out, "T4_accuracy_llm", pd.DataFrame(rows),
                       "T4. Accuracy with the real LLM (standard evaluator, norm variant), P = 8",
                       f"Compare every method with single_private (same per-group seeding, D1). Source: "
                       f"results/parallel/parallel_{run}.csv.")


def t5_consistency(out, notes, runs):
    md = ""
    for run, label in runs:
        d = load_parallel(run)
        if d is None:
            continue
        d = d[(d.P == 8) | d.method.str.startswith("single_private")]
        rows = []
        for _, r in order(d).iterrows():
            rows.append({"Dataset": r.dataset, "Method": r.method, "events": int(r.events),
                         "conflict events": int(r.conflict_events),
                         "across partitions": int(r.conflict_events_cross_part),
                         "extra templates": int(r.extra_templates),
                         "templates found": int(r.templates_found_norm), "true templates": int(r.templates_gt)})
        md += write_table(out, f"T5_consistency_{run}", pd.DataFrame(rows),
                          f"T5. Template consistency — {label}",
                          "conflict event = true event that received more than one template.")
    return md


def t6_reconcile(out, notes):
    import matplotlib.pyplot as plt
    import numpy as np
    f = latest("reconcile/reconcile_tuning_*.csv")
    if f is None:
        notes.append("T6/F4: reconciliation tuning missing")
        return ""
    d = pd.read_csv(f)
    d["threshold"] = d.threshold.astype(str)
    off, on = d[d.threshold == "off"].set_index("dataset"), d[d.threshold == "0.6"].set_index("dataset")
    rows = []
    for ds in [x for x in DATASETS if x in off.index]:
        rows.append({"Dataset": ds, "Templates": f"{off.loc[ds, 'templates_after']} → {on.loc[ds, 'templates_after']}",
                     "Wrong merges": int(on.loc[ds, "wrong_merges"]),
                     **{m: f"{pct(off.loc[ds, m + '_norm'])} → {pct(on.loc[ds, m + '_norm'])}"
                        for m in ("GA", "PA", "FGA", "FTA")}})
    md = write_table(out, "T6_reconcile_serial", pd.DataFrame(rows),
                     "T6. Reconciliation (threshold 0.6) applied to serial LibreLog output",
                     f"Tuning datasets only (the 6 accuracy datasets are held out). Source: {f.relative_to(ROOT)}.")
    cats = [r["Dataset"] for r in rows]
    fig, ax = plt.subplots(figsize=(8, 3.4), dpi=150)
    x = np.arange(len(cats))
    b, a = [100 * off.loc[c, "GA_norm"] for c in cats], [100 * on.loc[c, "GA_norm"] for c in cats]
    ax.vlines(x, b, a, color=GRID, linewidth=2)
    ax.scatter(x, b, s=40, color=COLOR["before"], label="serial", zorder=3, edgecolors="white", linewidths=2)
    ax.scatter(x, a, s=40, color=COLOR["after"], label="serial + reconciliation", zorder=3,
               edgecolors="white", linewidths=2)
    ax.set_xticks(x, cats)
    style(ax, "Grouping accuracy before and after reconciliation (serial LibreLog)", "GA (%)")
    ax.legend(frameon=False, fontsize=8, loc="lower left")
    fig.tight_layout()
    fig.savefig(out / "F4_reconcile_GA.png")
    plt.close(fig)
    return md


def t7_model(out, notes):
    f = latest("partitioning/grouping_speedup_model_*.csv")
    if f is None:
        notes.append("T7: grouping speedup model missing (bucket_grouping_time not finished)")
        return ""
    d = order(pd.read_csv(f))
    d = d[d.P == 8][["dataset", "buckets", "grouping_s_total", "largest_bucket_time_share", "serial_llm_s",
                     "gain_grouping", "speedup_length_seq", "speedup_split_seq", "gain_seq"]]
    return write_table(out, "T7_grouping_model", d,
                       "T7. Measured per-bucket grouping time and the modelled gain of splitting (P = 8)",
                       f"Source: {f.relative_to(ROOT)}.")


def t8_repeats(out, notes, base):
    """T8: run-to-run stability of the live-sharing methods (claim timing varies between runs)."""
    runs = [base] + sorted(Path(f).stem.replace("parallel_", "") for f in glob.glob(str(RES / "parallel" / f"parallel_{base}-r*.csv")))
    if len(runs) < 2:
        notes.append("T8: no repeat runs found")
        return ""
    k = ["dataset", "method"]
    cols = {}
    for r in runs:
        d = load_parallel(r)
        d = d[(d.P == 8) & d.method.str.endswith("_live")].drop_duplicates(k, keep="last")
        cols[r] = d.set_index(k).llm_calls_first
    j = pd.concat(cols, axis=1, join="inner").dropna()
    rows = []
    for ds in [x for x in DATASETS if x in j.index.get_level_values(0)]:
        for m in [m for m in HEADLINE if (ds, m) in j.index]:
            v = j.loc[(ds, m)]
            rng = int(v.max() - v.min())
            rows.append({"Dataset": ds, "Method": m, **{r: f"{int(v[r]):,}" for r in runs},
                         "Range": rng, "Range %": f"{100 * rng / v.mean():.1f}"})
    df = pd.DataFrame(rows)
    rngs = j.max(axis=1) - j.min(axis=1)
    note = (f"First LLM calls at P = 8, oracle LLM, {len(runs)} runs ({', '.join(runs)}). "
            f"{int((rngs == 0).sum())} of {len(j)} configurations identical in every run; "
            f"largest range {int(rngs.max())} calls ({100 * (rngs / j.mean(axis=1)).max():.1f}%). "
            f"Source: results/parallel/parallel_<run>.csv.")
    return write_table(out, "T8_repeats", df, "T8. Run-to-run stability of live sharing", note)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--oracle-run", default="oracle-main")
    ap.add_argument("--llm-run", default="llm-main")
    args = ap.parse_args()
    out = RES / "report" / datetime.now().strftime("%Y-%m-%d_%H%M")
    out.mkdir(parents=True, exist_ok=False)
    notes: list[str] = []
    runs = [(args.oracle_run, "oracle LLM"), (args.llm_run, "real LLM")]
    parts = [t1_serial(out, notes), t2_partition(out, notes), t3_calls(out, notes, runs),
             t4_accuracy(out, notes, args.llm_run), t5_consistency(out, notes, runs),
             t6_reconcile(out, notes), t7_model(out, notes),
             t8_repeats(out, notes, args.oracle_run)]
    readme = (f"# Report tables and figures ({out.name})\n\nBuilt by `python scripts/make_report.py` from "
              "the committed results in `results/`.\n\n")
    if notes:
        readme += "## Not yet available\n\n" + "\n".join(f"- {n}" for n in notes) + "\n\n"
    readme += "## Tables\n\n" + "\n".join(p for p in parts if p)
    figs = sorted(p.name for p in out.glob("*.png"))
    readme += "\n## Figures\n\n" + "\n".join(f"![{f}]({f})" for f in figs) + "\n"
    (out / "README.md").write_text(readme)
    print(f"report: {out.relative_to(ROOT)}  ({len(figs)} figures; {len(notes)} items not yet available)")
    for n in notes:
        print("  -", n)
    return 0


if __name__ == "__main__":
    sys.exit(main())
