"""
Serial LibreLog baseline (method `serial`), with checkpoint and resume.

The per-dataset loop replicates LibreLog's evaluator.py main loop
(lines 446-500) line for line, using LibreLog's own functions and classes:
seed, grouping tree, groups sorted shortest first, template memory, the
parser with self-reflection, appending results per group, LibreLog's own
scorer. The only differences are where the LLM runs (ServerPipeline) and the
checkpointing around the loop, which never changes what the algorithm does.

Checkpoint and resume:
- After every group, the parser's full state is saved atomically to
  checkpoint.pkl: the template memory, the event counter, the first/retry
  counters and timers, Python's random state (LibreLog samples logs with the
  global `random`), the finished groups, and the byte sizes of the two CSVs
  LibreLog appends to.
- On restart, grouping is recomputed (deterministic), the state is restored,
  the CSVs are truncated to the saved sizes (dropping a half-written group),
  and the loop continues with the next unfinished group. The result is the
  same as an uninterrupted run.
- A dataset with run_stats.json is finished and is skipped.
"""

from __future__ import annotations

import json
import os
import pickle
import random
import time
from datetime import datetime
from pathlib import Path

from pipeline.durable import intact, sync_dir, sync_file
from pipeline.librelog_bridge import DEFAULT_MODEL, ServerPipeline, import_librelog
from pipeline.scoring import score_librelog_output


def _save_checkpoint(path: Path, state: dict) -> None:
    tmp = path.with_suffix(".tmp")
    with open(tmp, "wb") as f:
        pickle.dump(state, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)  # atomic: a crash never leaves a half-written checkpoint
    sync_dir(path.parent)  # and the swap itself survives a power cut


def _size(p: Path) -> int:
    return p.stat().st_size if p.exists() else 0


def _truncate(p: Path, size: int) -> None:
    if p.exists():
        with open(p, "r+b") as f:
            f.truncate(size)


def run_serial(system: str, gt_csv: Path, out_root: Path, client, seed: int = 42,
               regex_sample: int = 3, model_path: str = DEFAULT_MODEL, log=print) -> dict:
    ev = import_librelog()
    out_path = out_root / system
    stats_file = out_path / "run_stats.json"
    if stats_file.exists():
        log(f"{system}: already finished, skipping ({stats_file})")
        return json.loads(stats_file.read_text())
    ckpt_file = out_path / "checkpoint.pkl"
    result_csv = out_path / f"{regex_sample}.csv"
    group_csv = out_path / "group.csv"
    if ckpt_file.exists():
        # Outputs damaged by an unclean shutdown cannot be resumed safely:
        # keep them aside for inspection and start this dataset again.
        with open(ckpt_file, "rb") as f:
            st0 = pickle.load(f)
        problems = [msg for ok, msg in (intact(result_csv, st0["result_csv_size"]),
                                        intact(group_csv, st0["group_csv_size"])) if not ok]
        if problems:
            aside = out_path.with_name(f"{system}.damaged-{datetime.now():%Y%m%d-%H%M%S}")
            out_path.rename(aside)
            log(f"{system}: outputs damaged ({'; '.join(problems)}); moved to {aside.name}, "
                f"starting this dataset again from scratch")
    out_path.mkdir(parents=True, exist_ok=True)
    setting = ev.benchmark_settings[system]

    # --- evaluator.py:446-475, unchanged apart from paths and the pipeline ---
    random.seed(seed)
    t_start = time.time()
    tree = ev.grouping.LogParser(rex=setting["regex"], depth=setting["depth"], st=setting["st"])
    logs = ev.read_column_from_csv(str(gt_csv))
    grouped_logs = tree.parse(logs)
    groups_dict = ev.group_logs_using_parser(grouped_logs)
    groups_dict = ev.sort_dict_by_content_length(groups_dict)
    t_grouping = time.time() - t_start
    log(f"{system}: {len(groups_dict)} groups for {len(logs)} logs (grouping {t_grouping:.1f}s)")

    pipe = ServerPipeline(client, model_path)
    regex_manager1 = ev.regex_manager.RegexTemplateManager()
    parser = ev.llama_parser.LogParser(
        pipeline=pipe, model=model_path, regex_manager1=regex_manager1,
        regex_sample=regex_sample, similarity="jaccard", do_self_reflection="True")
    pipe.parser = parser

    done: list = []
    elapsed_before = 0.0       # loop time spent in earlier sessions
    tree_time_saved = None
    resumes = 0
    if ckpt_file.exists():
        with open(ckpt_file, "rb") as f:
            st = pickle.load(f)
        regex_manager1 = st["regex_manager"]
        for k, v in st["parser_state"].items():
            setattr(parser, k, v)
        parser.regex_manager1 = regex_manager1
        random.setstate(st["random_state"])
        done = st["done_groups"]
        elapsed_before = st["elapsed_s"]
        tree_time_saved = st["tree_time"]
        resumes = st["resumes"] + 1
        _truncate(result_csv, st["result_csv_size"])
        _truncate(group_csv, st["group_csv_size"])
        log(f"{system}: resuming after {len(done)}/{len(groups_dict)} groups "
            f"({parser.stats['llm_calls_first']} first + {parser.stats['llm_calls_retry']} retry calls so far)")
    pipe._seen = (parser.stats["llm_calls_first"], parser.stats["llm_calls_retry"])
    done_set = set(done)

    t_loop = time.time()
    n = len(groups_dict)
    for i, eventid in enumerate(groups_dict.keys()):  # evaluator.py:476-483
        if eventid in done_set:
            continue
        ev.append_unique_to_csv(groups_dict[eventid], str(group_csv))
        logs_from_group = ev.get_logs_from_group(groups_dict[eventid])
        parser.current_group = eventid
        res_list = parser.parse(groups_dict[eventid], logs_from_group)
        ev.res_list_to_file(res_list, str(out_path), regex_sample=regex_sample)
        sync_file(result_csv)      # the checkpoint below records these bytes as final
        sync_file(group_csv)

        done.append(eventid)
        done_set.add(eventid)
        _save_checkpoint(ckpt_file, {
            "regex_manager": regex_manager1,
            "parser_state": {k: v for k, v in parser.__dict__.items()
                             if k not in ("pipeline", "regex_manager1")},
            "random_state": random.getstate(),
            "done_groups": done,
            "elapsed_s": elapsed_before + (time.time() - t_loop),
            "tree_time": tree_time_saved if tree_time_saved is not None else tree.total_time,
            "result_csv_size": _size(result_csv),
            "group_csv_size": _size(group_csv),
            "resumes": resumes,
            "saved_at": datetime.now().isoformat(timespec="seconds"),
        })
        if len(done) % 25 == 0 or len(done) == n:
            s = parser.stats
            log(f"{system}: {len(done)}/{n} groups, {s['llm_calls_first']} first + "
                f"{s['llm_calls_retry']} retry calls, {elapsed_before + time.time() - t_loop:.0f}s")

    loop_s = elapsed_before + (time.time() - t_loop)
    grouping_s = tree_time_saved if tree_time_saved is not None else tree.total_time
    total_s = t_grouping + loop_s if resumes == 0 else grouping_s + loop_s

    # --- LibreLog's own scorer (evaluator.py:496-499) ---
    sorted_csv = out_path / f"{regex_sample}_sorted.csv"
    ga_own, pa_own, event_count = ev.accuracy.evaluate_result(
        str(result_csv), str(gt_csv), str(sorted_csv), save_sorted=True)
    # --- standard Loghub-2.0 evaluator ---
    std = score_librelog_output(system, sorted_csv, gt_csv)

    run_stats = {
        "method": "serial", "dataset": system, "logs": len(logs), "groups": n,
        "seed": seed, "k": regex_sample,
        "llm_calls_first": parser.stats["llm_calls_first"],
        "llm_calls_retry": parser.stats["llm_calls_retry"],
        "oom_fallback_count": len(parser.stats["oom_fallbacks"]),
        "templates_in_memory": len(regex_manager1.regex_templates),
        "GA_own": ga_own, "PA_own": pa_own, "event_count_own": int(event_count),
        **std,
        "total_time_s": round(total_s, 1),
        "llm_parsing_time_s": round(parser.total_time - regex_manager1.total_time, 1),
        "grouping_time_s": round(grouping_s, 1),
        "regex_time_s": round(regex_manager1.total_time, 1),
        "resumes": resumes,
        "timing_note": "approximate (run was resumed)" if resumes else "",
    }
    stats_file.write_text(json.dumps(run_stats, indent=2, default=str))
    ckpt_file.unlink(missing_ok=True)
    return run_stats
