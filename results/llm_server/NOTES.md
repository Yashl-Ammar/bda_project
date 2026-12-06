# LLM server results

## latency_2026-11-30.csv

One row per LLM call, taken from the server's call log (`runs/llm_calls.jsonl`). `gen_s` is generation time measured on the server; `queue_wait_s` is the time spent waiting for the GPU.

- **Code:** `llm_server/` at commit `fe6c9b6`, run with `uvicorn ... --workers 1`.
- **Hardware:** RTX 3070 8 GB, WSL2, 12 GB RAM.
- **Model:** Llama-3-8B-Instruct, 4-bit NF4, greedy decoding, max_new_tokens 1024.
- **Prompt:** LibreLog's exact prompt (`llama_parser.py:155-176`) with 2–3 short logs.
- **Calls:**
  - Call 1 is `python -m llm_server.client` (`make llm-test`).
  - Calls 2–6 are five different log lists sent one after another from a short inline script.

| Measure | Value |
|---|---|
| Model load | 362 s (from `runs/llm_server.log`) |
| VRAM after loading | about 7.3 GB used on the card (nvidia-smi); 6.06 GB allocated by PyTorch |
| First call (warm-up) | 11.92 s |
| Later calls (2–6), server time | median 1.00 s, mean 0.99 s, range 0.83–1.14 s |
| Prompt / output tokens | about 170 / 13 |
| Generation speed | about 13.3 output tokens/s |
| Queue wait | 0 (one client) |

**Caveat:** these are short prompts. In the LibreLog reproduction, Proxifier averaged about 11 s per call (1,781.6 s for 157 calls), so call cost varies about 10× with prompt length.
