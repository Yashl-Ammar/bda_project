"""
Check that pipeline.librelog_bridge.fast_parse gives exactly LibreLog's LogParser.parse output.

    python scripts/check_fast_parse.py Apache Proxifier Zookeeper Linux

For each dataset: LibreLog's grouping tree on all logs (LineId order), then two LogParsers
with the oracle LLM (ground truth, no GPU) walk the groups in serial order, one with the
original parse and one with fast_parse. Compared after every group: the returned rows, the
mutated `logs` and group lists, the stored templates and the call counters. Each group is
parsed twice: once as in serial, and once more with the memory as it stands afterwards (then
most logs match memory, the path fast_parse rewrites), which is the situation of a partition
receiving shared templates.
Exit code 0 if everything is identical.
"""

from __future__ import annotations

import copy
import random
import sys
import time
import types
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pipeline.config import dataset_files, load_config  # noqa: E402
from pipeline.librelog_bridge import DEFAULT_MODEL, OraclePipeline, fast_parse, import_librelog  # noqa: E402


def make_parser(ev, truth):
    pipe = OraclePipeline(dict(truth))
    p = ev.llama_parser.LogParser(pipeline=pipe, model=DEFAULT_MODEL,
                                  regex_manager1=ev.regex_manager.RegexTemplateManager(),
                                  regex_sample=3, similarity="jaccard", do_self_reflection="True")
    pipe.parser = p
    return p


def main() -> int:
    cfg = load_config()
    ev = import_librelog()
    bad = 0
    for system in sys.argv[1:]:
        t0 = time.time()
        df = pd.read_csv(dataset_files(cfg, system)["structured"], usecols=["LineId", "Content", "EventTemplate"])
        df = df.sort_values("LineId")
        truth = {c.replace(",", ""): t for c, t in zip(df.Content, df.EventTemplate)}
        s = ev.benchmark_settings[system]
        tree = ev.grouping.LogParser(rex=s["regex"], depth=s["depth"], st=s["st"])
        groups = ev.group_logs_using_parser(tree.parse(list(df.Content)))
        order = sorted(groups, key=lambda e: len(groups[e][0]["Content"].split()))
        A, B = make_parser(ev, truth), make_parser(ev, truth)
        B.parse = types.MethodType(fast_parse, B)
        groups_checked = rows = 0
        for i, eid in enumerate(order):
            for rep in range(2):                      # rep 1: memory now covers this group
                ga, gb = copy.deepcopy(groups[eid]), copy.deepcopy(groups[eid])
                la, lb = ev.get_logs_from_group(ga), ev.get_logs_from_group(gb)
                random.seed(i * 2 + rep); ra = A.parse(ga, la)
                random.seed(i * 2 + rep); rb = B.parse(gb, lb)
                same = ([list(x) for x in ra] == [list(x) for x in rb] and la == lb and ga == gb
                        and A.regex_manager1.regex_templates == B.regex_manager1.regex_templates
                        and A.stats == B.stats and A.new_event == B.new_event)
                if not same:
                    bad += 1
                    print(f"  MISMATCH {system} group {eid} rep {rep}", flush=True)
                groups_checked += 1
                rows += len(ra)
        print(f"{system:10s} {len(order):5d} groups x2, {rows:,} rows compared, "
              f"calls {A.stats['llm_calls_first']}+{A.stats['llm_calls_retry']} vs "
              f"{B.stats['llm_calls_first']}+{B.stats['llm_calls_retry']}  "
              f"{'IDENTICAL' if not bad else 'DIFFERENT'}  [{time.time() - t0:.0f}s]", flush=True)
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
