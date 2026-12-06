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
