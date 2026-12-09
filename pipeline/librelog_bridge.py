"""
Run LibreLog's own code (~/librelog-repro/parser, read only) against the
shared LLM server instead of a local model.

LibreLog's parser needs only two things from its transformers `pipeline`:
- pipeline.tokenizer, to build the Llama-3 chat prompt (apply_chat_template)
  and the stop tokens;
- pipeline(prompt, ...), which returns [{"generated_text": prompt + answer}].

ServerPipeline provides both. It formats prompts with the model's own
tokenizer (CPU only) and sends the generation to llm_server, which loads the
model and decodes exactly as LibreLog does (4-bit NF4, greedy, same stop
tokens, max_new_tokens). A server out-of-memory error is raised as
torch.cuda.OutOfMemoryError, so LibreLog's own fallback (one fewer sampled
log) runs unchanged. No line of LibreLog's algorithm is modified.
"""

from __future__ import annotations

import importlib
import os
import sys
from pathlib import Path

REPRO_PARSER = Path.home() / "librelog-repro" / "parser"
DEFAULT_MODEL = os.environ.get(
    "LLM_MODEL_PATH", str(Path.home() / "librelog-repro" / "models" / "Meta-Llama-3-8B-Instruct"))


def import_librelog():
    """Import LibreLog's evaluator module (it parses argv on import, so give it none)."""
    if str(REPRO_PARSER) not in sys.path:
        sys.path.insert(0, str(REPRO_PARSER))
    if "evaluator" in sys.modules:
        return sys.modules["evaluator"]
    saved = sys.argv
    sys.argv = [saved[0]]
    try:
        return importlib.import_module("evaluator")
    finally:
        sys.argv = saved


class ServerPipeline:
    """Stand-in for a transformers text-generation pipeline, backed by llm_server."""

    def __init__(self, client, model_path: str = DEFAULT_MODEL):
        from transformers import AutoTokenizer
        self.tokenizer = AutoTokenizer.from_pretrained(model_path)
        self.client = client
        self.parser = None          # set to the LibreLog LogParser, to label call kinds
        self._seen = (0, 0)

    def _call_kind(self) -> str:
        """LibreLog increments its own first/retry counter just before each call."""
        if self.parser is None:
            return "other"
        now = (self.parser.stats["llm_calls_first"], self.parser.stats["llm_calls_retry"])
        kind = "retry" if now[1] > self._seen[1] else "first" if now[0] > self._seen[0] else "other"
        self._seen = now
        return kind

    def __call__(self, prompt, max_new_tokens=1024, eos_token_id=None, do_sample=False,
                 pad_token_id=None, **_):
        import torch
        from llm_server.client import LLMServerOOM
        if do_sample:
            raise ValueError("the shared server only decodes greedily, as LibreLog does")
        kind = self._call_kind()
        try:
            text = self.client.generate(prompt=prompt, call_kind=kind,
                                        max_new_tokens=max_new_tokens)
        except LLMServerOOM as e:
            raise torch.cuda.OutOfMemoryError(str(e)) from e
        return [{"generated_text": prompt + text}]


class OraclePipeline:
    """Stand-in LLM that answers instantly with the ground-truth template.

    Used to test the parallel machinery without the GPU, and to count LLM
    calls under a perfect model. It reads the sampled logs from LibreLog's
    own prompt ("Log list: [...]", commas already removed by LibreLog) and
    answers in the format the real model uses: the template between
    backticks, variables as <*>.
    """

    def __init__(self, truth: dict, model_path: str = DEFAULT_MODEL):
        from transformers import AutoTokenizer
        self.tokenizer = AutoTokenizer.from_pretrained(model_path)
        self.truth = {c.replace(",", ""): t for c, t in truth.items()}  # log -> template
        self.parser = None
        self.calls = 0
        self.misses = 0

    def __call__(self, prompt, **_):
        import ast
        i = prompt.rfind("Log list: ")
        j = prompt.find("<|eot_id|>", i)
        logs = ast.literal_eval(prompt[i + len("Log list: "):j])
        self.calls += 1
        template = next((self.truth[l] for l in logs if l in self.truth), None)
        if template is None:
            self.misses += 1
            template = logs[0]
        return [{"generated_text": prompt + "`" + template + "`"}]


def fast_parse(self, groups_from_parser, logs):
    """Drop-in replacement for LibreLog's LogParser.parse (llama_parser.py:610), same output.

    LibreLog's memory-hit loop calls logs.remove(log) and remove_first_matching_item for every
    log that matches a stored template: two O(n) list scans per log, so O(n^2) per group. That
    is harmless in serial LibreLog, where large groups rarely match memory, but with shared
    templates a partition's whole multi-million-log group can match templates that another
    partition published (BGL lsh_live stalled for 50+ min on one group, 2026-12-09).

    Equivalence: the regex manager does not change during the loop (it is only synced
    between groups), and matching depends only on the log text, so every occurrence of a
    matched text is matched. The original therefore removes ALL occurrences of matched texts
    from `logs` and ALL group entries whose Content is a matched text (the group's Contents
    are exactly `logs`), and appends [log, "0", regex] in reversed log order. This does the
    same with one pass, a per-text cache and in-place filtering. DEVIATIONS.md D8.
    """
    import re
    from datetime import datetime
    res_list = []
    start_time = datetime.now()
    if self.check_pre_logs(log_list=logs, dic=False):
        res_list = self.store_regx_for_logs(res_list, groups_from_parser,
                                            re.escape(logs[0]).replace("\\ ", " "))
    else:
        match = {}
        for log in logs[::-1]:
            if log not in match:
                match[log] = self.regex_manager1.find_matched_regex_template(log)
            if match[log]:
                res_list.append([log, "0", match[log]])
        logs[:] = [log for log in logs if not match[log]]
        groups_from_parser[:] = [g for g in groups_from_parser if not match.get(g["Content"])]
        if logs:
            log_regex = self.generate_log_template_using_pipeline(log_list=logs)
            res_list = self.store_regx_for_logs(res_list, groups_from_parser, log_regex)
    self.total_time += (datetime.now() - start_time).total_seconds()
    return res_list
