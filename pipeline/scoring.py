"""
Standard Loghub-2.0 scoring (GA, PA, FGA, FTA), shared by every method.

Uses the evaluator in our LUNAR reproduction (~/lunar-repro/utils, read only),
the same code that scored LibreLog in the reproduction
(~/lunar-repro/scripts/score_librelog.py), so the numbers stay comparable.
It replicates utils/evaluator_main.evaluator() without its file handling:
the ground-truth templates pass through correct_single_template, then the
same three metric functions run.

LibreLog writes regex templates ("(.*?)" for variables). Two variants:
- norm (main): regex -> <*> template, then correct_single_template, the
  normalization LUNAR applies to its own templates and to the ground truth.
- raw: regex -> <*> template only.
"""

from __future__ import annotations

import contextlib
import io
import re
import sys
from pathlib import Path

import pandas as pd

LUNAR_REPRO = Path.home() / "lunar-repro"

_GROUP = re.compile(r"(?<!\\)\(\.\*\?\)")


def _lunar():
    if str(LUNAR_REPRO) not in sys.path:
        sys.path.insert(0, str(LUNAR_REPRO))
    from LUNAR.llm_module.post_process import correct_single_template
    from utils.evaluator_fta import compute_template_level_accuracy
    from utils.evaluator_ga import compute_grouping_accuracy
    from utils.evaluator_pa import calculate_parsing_accuracy
    return (correct_single_template, compute_grouping_accuracy,
            calculate_parsing_accuracy, compute_template_level_accuracy)


def regex_to_template(rt) -> str:
    """LibreLog regex template -> <*> template (same as score_librelog.py)."""
    if not isinstance(rt, str):
        return ""
    if re.search(r"(?<!\\)\((?!\.\*\?\))", rt):
        raise ValueError(f"unexpected regex group in {rt!r}")
    t = _GROUP.sub("\x00", rt)
    if t.startswith("^"):
        t = t[1:]
    if t.endswith("$") and not t.endswith("\\$"):
        t = t[:-1]
    t = re.sub(r"\\(.)", r"\1", t)
    return t.replace("\x00", "<*>")


def score(system: str, predicted: pd.DataFrame, gt_csv: Path, variant: str = "norm") -> dict:
    """predicted: rows in ground-truth order with columns Content, EventTemplate (<*> form)."""
    correct, ga_fn, pa_fn, fta_fn = _lunar()
    gt = pd.read_csv(gt_csv, dtype=str, keep_default_na=False)
    if len(predicted) != len(gt) or not (predicted["Content"].values == gt["Content"].values).all():
        raise ValueError(f"{system}: predictions are not aligned with the ground truth")
    pred = pd.DataFrame({"LineId": gt["LineId"], "Content": gt["Content"],
                         "EventTemplate": predicted["EventTemplate"].fillna("")})
    if variant == "norm":
        pred["EventTemplate"] = pred["EventTemplate"].map(correct)
    gt = gt.copy()
    gt["EventTemplate"] = gt["EventTemplate"].map(correct)
    with contextlib.redirect_stdout(io.StringIO()):  # the metric functions print progress
        ga, fga = ga_fn(gt, pred, None)
        pa = pa_fn(gt, pred, None)
        tool_t, gt_t, fta, pta, rta = fta_fn(system, gt, pred, None)
    return {"GA": ga, "PA": pa, "FGA": fga, "FTA": fta, "PTA": pta, "RTA": rta,
            "templates_found": tool_t, "templates_gt": gt_t}


def score_librelog_output_pandas(system: str, sorted_csv: Path, gt_csv: Path) -> dict:
    """Score LibreLog's <K>_sorted.csv (Content, EventId, RegexTemplate) in both variants."""
    pred = pd.read_csv(sorted_csv, dtype=str, keep_default_na=False)
    pred["EventTemplate"] = pred["RegexTemplate"].map(regex_to_template)
    out = {}
    for variant in ("norm", "raw"):
        for k, v in score(system, pred, gt_csv, variant).items():
            out[f"{k}_{variant}" if k not in ("templates_gt",) else k] = v
    return out


# --------------------------------------------------------------------------
# Scalable scoring: the same metrics from counts of (true, predicted) pairs.
# --------------------------------------------------------------------------
# GA, PA, FGA and FTA depend only on how many lines carry each pair
# (ground-truth template, predicted template), so they are computed from that
# contingency table instead of from per-line DataFrames. Normalization runs
# once per distinct template. Memory is O(distinct pairs), a few thousand even
# on 16M-line datasets. metrics_from_pairs() follows utils/evaluator_ga.py,
# evaluator_pa.py and evaluator_fta.py rule for rule; it is checked against
# score() above on every dataset (results/scoring/).

def metrics_from_pairs(pairs: dict) -> dict:
    """pairs: {(true_template, predicted_template): line count}, both normalized."""
    from collections import defaultdict
    n = sum(pairs.values())
    gt_size, pred_size = defaultdict(int), defaultdict(int)
    preds_of_gt, gts_of_pred = defaultdict(set), defaultdict(set)
    correct_lines = 0
    for (g, p), c in pairs.items():
        gt_size[g] += c
        pred_size[p] += c
        preds_of_gt[g].add(p)
        gts_of_pred[p].add(g)
        if g == p:
            correct_lines += c
    acc_events = acc_templates = 0          # evaluator_ga.get_accuracy_ga
    for g, ps in preds_of_gt.items():
        if len(ps) == 1:
            p = next(iter(ps))
            if gt_size[g] == pred_size[p]:
                acc_events += gt_size[g]
                acc_templates += 1
    ga = acc_events / n
    pga, rga = acc_templates / len(pred_size), acc_templates / len(gt_size)
    fga = 2 * pga * rga / (pga + rga) if (pga or rga) else 0.0
    correct_t = sum(1 for p, gs in gts_of_pred.items() if gs == {p})   # evaluator_fta
    pta, rta = correct_t / len(pred_size), correct_t / len(gt_size)
    fta = 2 * pta * rta / (pta + rta) if (pta or rta) else 0.0
    return {"GA": ga, "PA": correct_lines / n, "FGA": fga, "FTA": fta, "PTA": pta, "RTA": rta,
            "templates_found": len(pred_size), "templates_gt": len(gt_size)}


def score_pairs(raw_pairs: dict) -> dict:
    """raw_pairs: {(true template as in the CSV, LibreLog regex): count} -> norm and raw scores."""
    correct = _lunar()[0]
    gt_norm, tmpl, tmpl_norm = {}, {}, {}
    out = {}
    for variant in ("norm", "raw"):
        pairs = {}
        for (g, rx), c in raw_pairs.items():
            if g not in gt_norm:
                gt_norm[g] = correct(g)
            if rx not in tmpl:
                tmpl[rx] = regex_to_template(rx)
            p = tmpl[rx]
            if variant == "norm":
                if p not in tmpl_norm:
                    tmpl_norm[p] = correct(p)
                p = tmpl_norm[p]
            key = (gt_norm[g], p)
            pairs[key] = pairs.get(key, 0) + c
        for k, v in metrics_from_pairs(pairs).items():
            out[k if k == "templates_gt" else f"{k}_{variant}"] = v
    return out


def pairs_from_sorted_csv(sorted_csv: Path, gt_csv: Path) -> dict:
    """Stream LibreLog's <K>_sorted.csv next to the ground truth (same row order)."""
    import csv
    csv.field_size_limit(1 << 30)
    pairs = {}
    with open(sorted_csv, newline="", encoding="utf-8") as fp, open(gt_csv, newline="", encoding="utf-8") as fg:
        rp, rg = csv.DictReader(fp), csv.DictReader(fg)
        n = 0
        for p, g in zip(rp, rg):
            n += 1
            if p["Content"] != g["Content"]:
                raise ValueError(f"row {n}: predictions are not aligned with the ground truth")
            key = (g["EventTemplate"], p["RegexTemplate"])
            pairs[key] = pairs.get(key, 0) + 1
        if next(rp, None) is not None or next(rg, None) is not None:
            raise ValueError("predictions and ground truth have different lengths")
    return pairs


def score_librelog_output(system: str, sorted_csv: Path, gt_csv: Path) -> dict:
    """Score LibreLog's <K>_sorted.csv (Content, EventId, RegexTemplate), norm and raw, streaming."""
    return score_pairs(pairs_from_sorted_csv(sorted_csv, gt_csv))
