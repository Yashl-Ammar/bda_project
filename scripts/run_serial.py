"""
Stage 2: serial LibreLog baseline on the shared LLM server.

    python scripts/run_serial.py Apache Zookeeper            # run (or resume) these
    python scripts/run_serial.py --run serial-seed42 Mac     # choose the run name

Raw outputs: runs/serial/<run>/<System>/ (LibreLog's CSVs, run_stats.json).
Results:     results/serial/serial_<run>.csv, one row per finished dataset.

Resume: if the run stops for any reason (crash, Ctrl+C, reboot, server
restart), run the same command again. Finished datasets are skipped, and an
unfinished one continues from its last finished group (pipeline/serial.py).
Needs the LLM server running (make llm-server).
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from llm_server.client import LLMClient  # noqa: E402
from pipeline.config import dataset_files, git_commit, load_config  # noqa: E402
from pipeline.serial import run_serial  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("datasets", nargs="+")
    ap.add_argument("--run", default="serial-seed42", help="run name (output folder)")
    ap.add_argument("--seed", type=int, default=None, help="default: librelog.seed in the config")
    args = ap.parse_args()

    cfg = load_config()
    seed = args.seed if args.seed is not None else cfg["librelog"]["seed"]
    out_root = cfg["paths"]["runs"] / "serial" / args.run
    res_dir = cfg["paths"]["results"] / "serial"
    res_dir.mkdir(parents=True, exist_ok=True)
    res_file = res_dir / f"serial_{args.run}.csv"

    def log(msg):
        print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)

    for system in args.datasets:
        client = LLMClient(url=cfg["llm"]["url"], run_id=f"{args.run}-{system}",
                           client_id="serial", timeout=cfg["llm"]["timeout_s"],
                           connect_retries=11)  # waits up to about 17 min for a server restart
        h = client.health()
        if h.get("status") != "ok":
            sys.exit(f"LLM server not ready: {h}")
        log(f"=== {system} (run {args.run}, seed {seed}) ===")
        stats = run_serial(system, dataset_files(cfg, system)["structured"], out_root, client,
                           seed=seed, regex_sample=cfg["librelog"]["regex_sample"], log=log)
        stats["server_calls"] = client.stats(f"{args.run}-{system}").get(f"{args.run}-{system}", {})
        stats["commit"] = git_commit()
        stats["finished_at"] = datetime.now().isoformat(timespec="seconds")
        log(f"{system}: GA {stats['GA_norm']:.3f}  PA {stats['PA_norm']:.3f}  FGA {stats['FGA_norm']:.3f}  "
            f"FTA {stats['FTA_norm']:.3f} (standard, norm) | own GA {stats['GA_own']:.4f} PA {stats['PA_own']:.4f} | "
            f"calls {stats['llm_calls_first']} + {stats['llm_calls_retry']} | {stats['total_time_s']:.0f}s")
        row = pd.DataFrame([{k: v for k, v in stats.items() if not isinstance(v, (dict, list))}])
        if res_file.exists():
            old = pd.read_csv(res_file)
            row = pd.concat([old[old.dataset != system], row], ignore_index=True)
        row.to_csv(res_file, index=False)
    return 0


if __name__ == "__main__":
    sys.exit(main())
