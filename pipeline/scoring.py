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


def score_librelog_output(system: str, sorted_csv: Path, gt_csv: Path) -> dict:
    """Score LibreLog's <K>_sorted.csv (Content, EventId, RegexTemplate) in both variants."""
    pred = pd.read_csv(sorted_csv, dtype=str, keep_default_na=False)
    pred["EventTemplate"] = pred["RegexTemplate"].map(regex_to_template)
    out = {}
    for variant in ("norm", "raw"):
        for k, v in score(system, pred, gt_csv, variant).items():
            out[f"{k}_{variant}" if k not in ("templates_gt",) else k] = v
    return out
