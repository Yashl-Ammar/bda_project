"""
Stages 4-5: LibreLog on Spark partitions, with private caches, a shared
Redis template store, sharing between rounds, or one global LLM loop.

A method is <partitioner>_<sharing>:
- partitioner: single (one partition, i.e. serial), hash, length,
  random_split, lsh (pipeline/partitioning.py)
- sharing:
  - private: each partition has its own template memory (as in UNLEASH)
  - live:    all partitions share one memory through Redis, with claims (D2, D3)
  - rounds:  each partition's groups are cut into R rounds (shortest first);
             round r is one Spark job; templates found in rounds < r are pulled
             at the start of round r, never during a round (D6)
  - exact:   only with `length` (length_exact): Spark groups the length buckets
             in parallel, then the driver runs ONE LLM loop over all groups in
             serial's order with one memory (D7). Same groups, order and calls
             as single_private; only grouping is parallel.

Each Spark partition runs LibreLog's own pipeline on its logs, in LineId
order, exactly like the serial loop: grouping tree, groups sorted shortest
first, template memory, LLM with self-reflection. LibreLog's code is
imported read-only. Every change is listed in DEVIATIONS.md.

Checkpoint and resume: each partition saves its state after every group in
runs/.../part-NNNN/ (same scheme as pipeline/serial.py) and writes done.json
when it finishes. length_exact also saves each length bucket's groups once
(groups/len-NNNN.pkl). Rerunning the same command skips finished work.
"""

from __future__ import annotations

import contextlib
import csv
import json
import os
import pickle
import random
import time
import zlib
from collections import OrderedDict
from datetime import datetime
from pathlib import Path

from pipeline.durable import intact, sync_dir, sync_file

PARTITIONERS = ("single", "hash", "length", "random_split", "lsh")
SHARING = ("private", "live", "rounds", "exact")


def parse_method(method: str):
    for p in PARTITIONERS:
        if method.startswith(p + "_") and method[len(p) + 1:] in SHARING:
            s = method[len(p) + 1:]
            if s == "exact" and p != "length":
                break
            return p, s
    raise ValueError(f"unknown method {method!r}")


def group_seed(base: int, logs) -> int:
    return (base * 1_000_003 + zlib.crc32(min(logs).encode("utf-8"))) & 0xFFFFFFFF


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    sync_dir(path.parent)


# --------------------------------------------------------------------------
# Worker side (runs inside a Spark Python worker, or on the driver for exact)
# --------------------------------------------------------------------------

def _shared_manager_class(ev, store, owner: str):
    Base = ev.regex_manager.RegexTemplateManager
    lkey = store.key("templates", "list")

    class SharedTemplateManager(Base):
        """LibreLog's template memory, mirrored to a Redis list.

        Each pushed item records the round it was found in (0 for live
        sharing). sync(before_round=r) pulls only items of rounds < r; those
        always form a prefix of the list, because round r's Spark job starts
        only after round r-1's has finished.
        """

        def __init__(self):
            super().__init__()
            self.cursor = 0
            self.syncing = False
            self.published = 0
            self.pulled = 0
            self.round = 0

        def add_regex_template(self, regex_template, log=False):
            before = len(self.regex_template_set)
            out = super().add_regex_template(regex_template, log)
            if not self.syncing and len(self.regex_template_set) > before:
                store.r.rpush(lkey, json.dumps([regex_template, log, owner, self.round]))
                self.published += 1
            return out

        def sync(self, before_round=None):
            items = store.r.lrange(lkey, self.cursor, -1)
            self.syncing = True
            try:
                for it in items:
                    regex, log, who, *rest = json.loads(it)
                    if before_round is not None and (rest[0] if rest else 0) >= before_round:
                        break
                    self.cursor += 1
                    if who == owner:
                        continue
                    before = len(self.regex_template_set)
                    super().add_regex_template(regex, log)
                    self.pulled += len(self.regex_template_set) - before
            finally:
                self.syncing = False
    return SharedTemplateManager


def _parse_partition(idx: int, contents, truth: dict, conf: dict, pdir: Path,
                     groups: "OrderedDict | None" = None, n_logs: int | None = None,
                     grouping_s: float = 0.0) -> dict | None:
    """Parse one partition (or, with `groups`, the global loop of length_exact).

    groups: optional ordered {EventId: loader}, loader() -> (group records,
    {content: true template} or None). Without it, the grouping tree runs here
    on `contents`. Returns the partition's stats, or None if a round of a
    rounds run ended before the partition's last group.
    """
    import types
    from pipeline.librelog_bridge import OraclePipeline, ServerPipeline, fast_parse, import_librelog
    ev = import_librelog()
    sharing = conf["sharing"]
    shared = sharing in ("live", "rounds")
    owner = f"p{idx}"
    store = None
    if shared:
        from pipeline.store import RunStore
        store = RunStore(conf["cfg"], conf["run_id"])

    t0 = time.time()
    if groups is None:
        setting = ev.benchmark_settings[conf["system"]]
        tree = ev.grouping.LogParser(rex=setting["regex"], depth=setting["depth"], st=setting["st"])
        grouped = tree.parse(list(contents))
        groups_dict = ev.sort_dict_by_content_length(ev.group_logs_using_parser(grouped))
        t_group = time.time() - t0
        n_logs = len(contents)
    else:
        groups_dict = groups
        t_group = grouping_s

    if conf["oracle"]:
        pipe = OraclePipeline(truth or {}, conf["model_path"])
    else:
        from llm_server.client import LLMClient
        client = LLMClient(url=conf["cfg"]["llm"]["url"], run_id=conf["run_id"], client_id=owner,
                           timeout=conf["cfg"]["llm"]["timeout_s"], connect_retries=11)
        pipe = ServerPipeline(client, conf["model_path"])
    mgr = _shared_manager_class(ev, store, owner)() if shared else ev.regex_manager.RegexTemplateManager()
    parser = ev.llama_parser.LogParser(
        pipeline=pipe, model=conf["model_path"], regex_manager1=mgr,
        regex_sample=conf["k"], similarity="jaccard", do_self_reflection="True")
    parser.parse = types.MethodType(fast_parse, parser)        # D8: same output, linear time
    pipe.parser = parser

    result_csv = pdir / f"{conf['k']}.csv"
    ckpt = pdir / "checkpoint.pkl"
    st = {"done": [], "claims_won": 0, "claims_waited": 0, "claim_wait_s": 0.0,
          "loop_s": 0.0, "grouping_s": t_group, "resumes": 0}
    mgr_fields = ("regex_templates", "regex_template_set", "total_time",
                  "cursor", "published", "pulled")
    if ckpt.exists():
        with open(ckpt, "rb") as f:
            saved = pickle.load(f)
        st = saved["st"]
        st["resumes"] += 1
        for k, v in saved["parser"].items():
            setattr(parser, k, v)
        for k, v in saved["mgr"].items():
            setattr(mgr, k, v)
        with open(result_csv, "r+b") as f:
            f.truncate(saved["csv_size"])
    if hasattr(pipe, "_seen"):
        pipe._seen = (parser.stats["llm_calls_first"], parser.stats["llm_calls_retry"])
    done = set(st["done"])
    ttl = conf["cfg"]["redis"]["claim_ttl_s"]

    # rounds (D6): group i of n belongs to round i*R//n; this job does rounds <= r
    eids = list(groups_dict.keys())
    last_round = True
    if sharing == "rounds":
        R, r = conf["rounds"], conf["round"]
        n = len(eids)
        eids = [e for i, e in enumerate(eids) if i * R // max(n, 1) <= r]
        last_round = r == R - 1
        mgr.round = r
        mgr.sync(before_round=r)                                # templates of earlier rounds

    t_loop = time.time()
    for eid in eids:
        if eid in done:
            continue
        group = groups_dict[eid]
        if callable(group):                                    # length_exact: load from disk
            group, gtruth = group()
            if gtruth:
                pipe.truth.update({c.replace(",", ""): t for c, t in gtruth.items()})
        logs = ev.get_logs_from_group(group)
        random.seed(group_seed(conf["seed"], logs))            # D1
        parser.current_group = eid
        won = False
        if sharing == "live":
            mgr.sync()                                         # D2
            ckey = store.key("claim", zlib.crc32(group[0]["EventTemplate"].encode()).__str__()
                             + ":" + str(len(logs[0].split())))
            won = bool(store.r.set(ckey, owner, nx=True, ex=ttl))  # D3
            if won:
                st["claims_won"] += 1
            else:
                st["claims_waited"] += 1
                w0 = time.time()
                while time.time() - w0 < ttl:
                    v = store.r.get(ckey)
                    if v is None or v == "done":
                        break
                    time.sleep(0.05)
                st["claim_wait_s"] += time.time() - w0
                mgr.sync()
        res = parser.parse(group, logs)
        if won:
            store.r.set(ckey, "done")
        ev.res_list_to_file(res, str(pdir), regex_sample=conf["k"])
        sync_file(result_csv)          # the checkpoint below records these bytes as final

        done.add(eid)
        st["done"].append(eid)
        st["loop_s"] += time.time() - t_loop
        t_loop = time.time()
        if groups is not None and len(done) % 25 == 0:
            print(f"[{datetime.now():%H:%M:%S}] {len(done)}/{len(groups_dict)} groups, "
                  f"{parser.stats['llm_calls_first']} first + {parser.stats['llm_calls_retry']} retry",
                  flush=True)
        _atomic_write_bytes(ckpt, pickle.dumps({
            "st": st,
            "parser": {k: v for k, v in parser.__dict__.items()
                       if k not in ("pipeline", "regex_manager1", "parse")},
            "mgr": {k: getattr(mgr, k) for k in mgr_fields if hasattr(mgr, k)},
            "csv_size": result_csv.stat().st_size,
        }))

    if not last_round:
        return None
    stats = {
        "part": idx, "logs": n_logs, "groups": len(groups_dict),
        "llm_calls_first": parser.stats["llm_calls_first"],
        "llm_calls_retry": parser.stats["llm_calls_retry"],
        "oom_fallbacks": len(parser.stats["oom_fallbacks"]),
        "templates_in_memory": len(mgr.regex_templates),
        "templates_published": getattr(mgr, "published", 0),
        "templates_pulled": getattr(mgr, "pulled", 0),
        "claims_won": st["claims_won"], "claims_waited": st["claims_waited"],
        "claim_wait_s": round(st["claim_wait_s"], 2),
        "grouping_s": round(st["grouping_s"], 2), "loop_s": round(st["loop_s"], 2),
        "llm_parsing_s": round(parser.total_time - mgr.total_time, 2),
        "memory_search_s": round(mgr.total_time, 2),
        "oracle_misses": getattr(pipe, "misses", 0),
        "resumes": st["resumes"],
    }
    if not result_csv.exists():           # every group was empty
        result_csv.write_text("Content,EventId,RegexTemplate\n")
    sync_file(result_csv)
    stats["csv_size"] = result_csv.stat().st_size
    return stats


def _check_partition(pdir: Path, k: int) -> None:
    """Move a partition whose outputs were damaged by an unclean shutdown aside."""
    result_csv, done_file, ckpt = pdir / f"{k}.csv", pdir / "done.json", pdir / "checkpoint.pkl"
    try:
        if done_file.exists():
            ok, msg = intact(result_csv, json.loads(done_file.read_text()).get("csv_size", 0))
        elif ckpt.exists():
            with open(ckpt, "rb") as f:
                ok, msg = intact(result_csv, pickle.load(f)["csv_size"])
        else:
            return
    except Exception as e:                # unreadable done.json or checkpoint
        ok, msg = False, f"unreadable state: {e!r}"
    if not ok:
        aside = pdir.with_name(f"{pdir.name}.damaged-{datetime.now():%Y%m%d-%H%M%S}")
        pdir.rename(aside)
        pdir.mkdir()
        (pdir / "parser.log").write_text(f"previous attempt damaged ({msg}); moved to {aside.name}\n")


def _write_done(pdir: Path, stats: dict) -> None:
    _atomic_write_bytes(pdir / "done.json", json.dumps(stats, indent=1).encode())


def _predictions(idx: int, rows: list, result_csv: Path):
    """Yield (LineId, part, regex) for `rows` from a LibreLog result CSV (keyed by content)."""
    want = {r[1] for r in rows}
    regex_of = {}
    csv.field_size_limit(1 << 30)
    with open(result_csv, newline="", encoding="utf-8") as f:
        rd = csv.reader(f)
        next(rd, None)
        for row in rd:
            if len(row) >= 3 and row[0] in want:
                regex_of[row[0]] = row[2]
    for line_id, content, *_ in rows:
        yield (int(line_id), idx, regex_of.get(content, ""))


def run_partition(idx: int, it, conf: dict):
    """Spark mapPartitionsWithIndex body: yields (LineId, part, regex).

    For rounds runs, rounds before the last only parse and yield nothing.
    """
    rows = sorted((v for _, v in it), key=lambda r: r[0])   # LineId order, as in serial
    if not rows:
        return
    pdir = Path(conf["out_dir"]) / f"part-{idx:04d}"
    pdir.mkdir(parents=True, exist_ok=True)
    _check_partition(pdir, conf["k"])
    if not (pdir / "done.json").exists():
        contents = [r[1] for r in rows]
        truth = {r[1]: r[2] for r in rows} if conf["oracle"] else {}
        with open(pdir / "parser.log", "a") as logf, contextlib.redirect_stdout(logf):
            stats = _parse_partition(idx, contents, truth, conf, pdir)
        if stats is None:                 # a round before the last
            return
        _write_done(pdir, stats)
    yield from _predictions(idx, rows, pdir / f"{conf['k']}.csv")


# --------------------------------------------------------------------------
# length_exact (D7): parallel grouping per length bucket, one global LLM loop
# --------------------------------------------------------------------------

def group_buckets(idx: int, it, conf: dict):
    """Spark body: group every length bucket of this partition with LibreLog's
    tree and save the groups to groups/len-NNNN.pkl (once; reused on resume).
    Yields index rows (EventId, words in first log, length, logs, bucket grouping s)."""
    from pipeline.librelog_bridge import import_librelog
    ev = import_librelog()
    setting = ev.benchmark_settings[conf["system"]]
    gdir = Path(conf["out_dir"]) / "groups"
    gdir.mkdir(parents=True, exist_ok=True)
    by_len = {}
    for _, (line_id, content, true_t, length) in it:
        by_len.setdefault(length, []).append((line_id, content, true_t))
    for length, rows in by_len.items():
        f = gdir / f"len-{length:04d}.pkl"
        if not f.exists():
            rows.sort(key=lambda r: r[0])
            contents = [r[1] for r in rows]
            tree = ev.grouping.LogParser(rex=setting["regex"], depth=setting["depth"], st=setting["st"])
            t = time.time()
            groups_dict = ev.group_logs_using_parser(tree.parse(contents))
            dt = time.time() - t
            truth = {r[1]: r[2] for r in rows} if conf["oracle"] else None
            index = [(eid, len(g[0]["Content"].split()), length, len(g), dt) for eid, g in groups_dict.items()]
            payload = {"index": index, "groups": {
                eid: (g, {r["Content"]: truth[r["Content"]] for r in g} if truth else None)
                for eid, g in groups_dict.items()}}
            _atomic_write_bytes(f, pickle.dumps(payload, protocol=pickle.HIGHEST_PROTOCOL))
            del payload, groups_dict, contents
        else:
            with open(f, "rb") as fh:
                index = pickle.load(fh)["index"]
        yield from index


class BucketGroups:
    """Ordered {EventId: loader} over the saved bucket files, with a small cache."""

    def __init__(self, gdir: Path, index: list, cache: int = 2):
        self.gdir, self.cache, self.loaded = gdir, cache, OrderedDict()
        # serial: groupby(EventId) gives EventId order, then a stable sort by
        # the word count of each group's first log (sort_dict_by_content_length)
        index = sorted(index, key=lambda r: (r[1], r[0]))
        self.order = OrderedDict((eid, length) for eid, _, length, *_ in index)

    def _bucket(self, length):
        if length not in self.loaded:
            with open(self.gdir / f"len-{length:04d}.pkl", "rb") as f:
                self.loaded[length] = pickle.load(f)["groups"]
            while len(self.loaded) > self.cache:
                self.loaded.popitem(last=False)
        self.loaded.move_to_end(length)
        return self.loaded[length]

    def keys(self):
        return self.order.keys()

    def __len__(self):
        return len(self.order)

    def __getitem__(self, eid):
        length = self.order[eid]
        return lambda: self._bucket(length)[eid]


def run_exact_loop(conf: dict, index: list) -> dict:
    """Driver side of length_exact: the global LLM loop over all groups."""
    out = Path(conf["out_dir"])
    pdir = out / "part-0000"
    pdir.mkdir(parents=True, exist_ok=True)
    _check_partition(pdir, conf["k"])
    done_file = pdir / "done.json"
    if done_file.exists():
        return json.loads(done_file.read_text())
    groups = BucketGroups(out / "groups", index)
    bucket_s = {}
    for _, _, length, _, dt in index:
        bucket_s[length] = dt
    with open(pdir / "parser.log", "a") as logf, contextlib.redirect_stdout(logf):
        stats = _parse_partition(0, None, None, conf, pdir, groups=groups,
                                 n_logs=sum(r[3] for r in index),
                                 grouping_s=sum(bucket_s.values()))
    _write_done(pdir, stats)
    return stats


def exact_predictions(idx: int, it, conf: dict):
    rows = sorted((v for _, v in it), key=lambda r: r[0])
    if rows:
        yield from _predictions(idx, rows, Path(conf["out_dir"]) / "part-0000" / f"{conf['k']}.csv")
