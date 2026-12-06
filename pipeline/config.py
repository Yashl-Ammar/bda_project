"""Load configs/default.yaml and resolve paths relative to the repo root."""

from __future__ import annotations

import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


def load_config(path: str | Path = ROOT / "configs" / "default.yaml") -> dict:
    with open(path) as f:
        cfg = yaml.safe_load(f)
    cfg["paths"] = {k: (ROOT / v).resolve() for k, v in cfg["paths"].items()}
    return cfg


def dataset_files(cfg: dict, system: str) -> dict[str, Path]:
    d = cfg["paths"]["data"] / system
    return {
        "log": d / f"{system}_full.log",
        "structured": d / f"{system}_full.log_structured.csv",
        "templates": d / f"{system}_full.log_templates.csv",
    }


def git_commit() -> str:
    """Commit hash of the code, with '-dirty' if there are uncommitted changes."""
    def run(*args):
        return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    h = run("rev-parse", "--short", "HEAD")
    return h + ("-dirty" if run("status", "--porcelain", "--untracked-files=no") else "")
