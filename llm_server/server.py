"""
Shared LLM server for the cache-aware distributed log-parsing project.

Every Spark partition sends its template-cache misses here, so one model on
one GPU serves the whole pipeline. The model is loaded and called exactly as
in the LibreLog reproduction (librelog-repro/parser/evaluator.py and
parser/llama_parser.py):

  * transformers "text-generation" pipeline, device_map="auto"
  * 4-bit NF4 (bitsandbytes), bf16 compute, no double quantization
  * memory-efficient and flash SDP attention disabled
  * greedy decoding (do_sample=False), max_new_tokens=1024
  * stop tokens: eos_token_id and <|eot_id|>; pad_token_id = eos_token_id
  * the response is generated_text[len(prompt):]

Requests are served one at a time (batch size 1, as in the reproduction), so
outputs match the serial baseline. Each call is counted per run and per
call kind ("first" / "retry"), and appended to a JSONL call log.

Run (one worker only, since each worker would load its own copy of the model):
    uvicorn llm_server.server:app --host 127.0.0.1 --port 8000 --workers 1

Environment variables:
    LLM_MODEL_PATH  path to the model (default ~/librelog-repro/models/Meta-Llama-3-8B-Instruct)
    LLM_CALL_LOG    JSONL file for per-call records (default runs/llm_calls.jsonl)
"""

from __future__ import annotations

import json
import os
import threading
import time
from collections import defaultdict
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal, Optional

import torch
import transformers
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from transformers import BitsAndBytesConfig

MODEL_PATH = os.environ.get(
    "LLM_MODEL_PATH",
    str(Path.home() / "librelog-repro" / "models" / "Meta-Llama-3-8B-Instruct"),
)
CALL_LOG = Path(os.environ.get("LLM_CALL_LOG", "runs/llm_calls.jsonl"))

_state: dict = {}                    # pipeline, terminators, loaded_at
_gpu_lock = threading.Lock()         # one generation at a time on the GPU
_stats_lock = threading.Lock()       # protects _stats and the call log
_stats: dict = defaultdict(lambda: defaultdict(float))  # run_id -> counter -> value


# --------------------------------------------------------------------------- #
# Model loading: identical to librelog-repro/parser/evaluator.py
# --------------------------------------------------------------------------- #
def load_pipeline():
    torch.backends.cuda.enable_mem_efficient_sdp(False)
    torch.backends.cuda.enable_flash_sdp(False)
    pipe = transformers.pipeline(
        "text-generation",
        model=MODEL_PATH,
        model_kwargs={
            "torch_dtype": torch.bfloat16,
            "quantization_config": BitsAndBytesConfig(
                load_in_4bit=True,
                bnb_4bit_quant_type="nf4",
                bnb_4bit_compute_dtype=torch.bfloat16,
                bnb_4bit_use_double_quant=False,
            ),
        },
        device_map="auto",
    )
    terminators = [
        pipe.tokenizer.eos_token_id,
        pipe.tokenizer.convert_tokens_to_ids("<|eot_id|>"),
    ]
    return pipe, terminators


@asynccontextmanager
async def lifespan(app: FastAPI):
    print(f"[llm_server] loading {MODEL_PATH} ...", flush=True)
    t0 = time.time()
    pipe, terminators = load_pipeline()
    _state.update(pipeline=pipe, terminators=terminators, loaded_at=time.time())
    CALL_LOG.parent.mkdir(parents=True, exist_ok=True)
    print(f"[llm_server] ready in {time.time() - t0:.1f}s", flush=True)
    yield
    _state.clear()


app = FastAPI(title="BDA shared LLM server", lifespan=lifespan)


# --------------------------------------------------------------------------- #
# Request / response schemas
# --------------------------------------------------------------------------- #
class GenerateRequest(BaseModel):
    # Send either chat messages (the server applies the Llama-3 chat template,
    # exactly as LibreLog does) or a prompt that is already templated.
    messages: Optional[list[dict]] = None
    prompt: Optional[str] = None
    max_new_tokens: int = 1024
    call_kind: Literal["first", "retry", "other"] = "other"
    run_id: str = "default"      # experiment / configuration name
    client_id: str = "unknown"   # e.g. "partition-3"


class GenerateResponse(BaseModel):
    text: str
    prompt_tokens: int
    output_tokens: int
    queue_wait_s: float = Field(description="time spent waiting for the GPU")
    gen_s: float = Field(description="time spent generating")


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _record(run_id: str, entry: dict, counters: dict) -> None:
    with _stats_lock:
        s = _stats[run_id]
        for k, v in counters.items():
            s[k] += v
        with CALL_LOG.open("a") as f:
            f.write(json.dumps(entry) + "\n")


def _build_prompt(req: GenerateRequest) -> str:
    if (req.messages is None) == (req.prompt is None):
        raise HTTPException(422, "send exactly one of 'messages' or 'prompt'")
    if req.prompt is not None:
        return req.prompt
    tok = _state["pipeline"].tokenizer
    # Same call as llama_parser.generate_prompt_with_log_list
    return tok.apply_chat_template(req.messages, tokenize=False, add_generation_prompt=True)


# --------------------------------------------------------------------------- #
# Endpoints
# --------------------------------------------------------------------------- #
@app.post("/generate", response_model=GenerateResponse)
def generate(req: GenerateRequest):
    # Sync endpoint: FastAPI runs it in a thread pool, so concurrent requests
    # from several partitions queue on _gpu_lock and are served one by one.
    pipe = _state["pipeline"]
    prompt = _build_prompt(req)
    t_arrive = time.time()

    with _gpu_lock:
        t_start = time.time()
        try:
            outputs = pipe(
                prompt,
                max_new_tokens=req.max_new_tokens,
                eos_token_id=_state["terminators"],
                do_sample=False,
                pad_token_id=pipe.tokenizer.eos_token_id,
            )
        except torch.cuda.OutOfMemoryError:
            torch.cuda.empty_cache()
            _record(
                req.run_id,
                {"ts": t_arrive, "run_id": req.run_id, "client_id": req.client_id,
                 "call_kind": req.call_kind, "oom": True},
                {"oom": 1},
            )
            # The client re-raises this so the parser can apply LibreLog's own
            # fallback (fewer sampled logs in the prompt) and call again.
            raise HTTPException(507, "cuda_out_of_memory")
        t_end = time.time()

    text = outputs[0]["generated_text"][len(prompt):]
    tok = pipe.tokenizer
    prompt_tokens = len(tok(prompt, add_special_tokens=False).input_ids)
    output_tokens = len(tok(text, add_special_tokens=False).input_ids)
    queue_wait, gen = t_start - t_arrive, t_end - t_start

    _record(
        req.run_id,
        {"ts": t_arrive, "run_id": req.run_id, "client_id": req.client_id,
         "call_kind": req.call_kind, "prompt_tokens": prompt_tokens,
         "output_tokens": output_tokens, "queue_wait_s": round(queue_wait, 4),
         "gen_s": round(gen, 4), "oom": False},
        {"calls_total": 1, f"calls_{req.call_kind}": 1,
         "prompt_tokens": prompt_tokens, "output_tokens": output_tokens,
         "queue_wait_s": queue_wait, "gen_s": gen},
    )
    return GenerateResponse(text=text, prompt_tokens=prompt_tokens,
                            output_tokens=output_tokens,
                            queue_wait_s=queue_wait, gen_s=gen)


@app.get("/health")
def health():
    ready = "pipeline" in _state
    info = {"status": "ok" if ready else "loading", "model": MODEL_PATH}
    if torch.cuda.is_available():
        info["gpu"] = torch.cuda.get_device_name(0)
        info["vram_allocated_gb"] = round(torch.cuda.memory_allocated(0) / 1e9, 2)
    return info


@app.get("/stats")
def get_stats(run_id: Optional[str] = None):
    with _stats_lock:
        if run_id is not None:
            return {run_id: dict(_stats.get(run_id, {}))}
        return {k: dict(v) for k, v in _stats.items()}


@app.post("/stats/reset")
def reset_stats(run_id: Optional[str] = None):
    with _stats_lock:
        if run_id is None:
            _stats.clear()
        else:
            _stats.pop(run_id, None)
    return {"reset": run_id or "all"}
