"""
LibreLog's per-dataset settings, read from the reproduction without importing
it (importing evaluator.py would load torch). Keeping one source for log
formats and masking regexes means every method preprocesses logs exactly as
LibreLog does.
"""

from __future__ import annotations

import ast
from functools import lru_cache
from pathlib import Path

import regex as re  # same module as LibreLog's grouping.py

EVALUATOR = Path.home() / "librelog-repro" / "parser" / "evaluator.py"  # read only


@lru_cache(maxsize=1)
def benchmark_settings() -> dict:
    for node in ast.parse(EVALUATOR.read_text()).body:
        if isinstance(node, ast.Assign) and any(
                getattr(t, "id", None) == "benchmark_settings" for t in node.targets):
            return ast.literal_eval(node.value)
    raise RuntimeError(f"benchmark_settings not found in {EVALUATOR}")


def generate_logformat_regex(logformat: str):
    """Identical to evaluator.py:222 (Loghub's header regex)."""
    headers = []
    splitters = re.split(r"(<[^<>]+>)", logformat)
    regex = ""
    for k in range(len(splitters)):
        if k % 2 == 0:
            regex += re.sub(" +", r"\\s+", splitters[k])
        else:
            header = splitters[k].strip("<").strip(">")
            regex += "(?P<%s>.*?)" % header
            headers.append(header)
    return headers, re.compile("^" + regex + "$")


def mask(line: str, compiled_rex: list) -> str:
    """LibreLog's preprocessing (grouping.py:248): each regex match becomes <*>."""
    for r in compiled_rex:
        line = r.sub("<*>", line)
    return line


def tokenize(masked: str) -> list[str]:
    """LibreLog's tokenization (grouping.py:212): strip, then whitespace split."""
    return masked.strip().split()
