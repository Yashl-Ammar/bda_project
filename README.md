# Cache-Aware Distributed LLM Log Parsing

CS-895 Big Data Analytics, Fall 2026 · Yashl Ammar (539245) · Zarshina Baltistani (498673)

We run the LLM log parser [LibreLog](https://github.com/zeyang919/LibreLog) (ICSE 2025) in parallel on Spark, with partitions sharing one template store in Redis.

**The problem:** parallel LLM log parsers give each worker its own template cache. LUNAR does it per length bucket, UNLEASH per chunk. When one template's logs land on different workers, each worker calls the LLM again and may produce a different template for the same event.

**What we test:** whether a shared store keeps LLM calls and template consistency at serial level. The supporting techniques are MapReduce word counts, MinHash/LSH partitioning with salting, Redis atomic claims, and MinHash reconciliation.

- **Plan, stages and experiment matrix:** [`docs/PLAN.md`](docs/PLAN.md)
- **Gaps in the base papers (LibreLog, LUNAR, UNLEASH, MicLog), and how we address them:** [`docs/GAP_ANALYSIS.md`](docs/GAP_ANALYSIS.md)

## Repository layout

| Path | Contents |
|---|---|
| `configs/default.yaml` | Settings shared by every method (paths, Spark, Redis, LLM, LibreLog parameters). Kept fixed for fair comparisons |
| `pipeline/` | Spark pipeline code: config loading, Spark session, Redis store with one namespace per run |
| `llm_server/` | Shared LLM server (FastAPI, Llama-3-8B-Instruct 4-bit, one request at a time) and its client |
| `scripts/` | Dataset download, D1/D2 diagnostics, smoke test |
| `results/` | Every result used in the report, with provenance notes (see `results/README.md`) |
| `docs/` | Plan and gap analysis |
| `data/`, `runs/` | Datasets and raw outputs (not in Git) |

## Setup

Tested on WSL2 Ubuntu with 12 cores, 12 GB RAM and an RTX 3070 (8 GB).

1. **Install system packages:** Java 21, Redis running as a service on `localhost:6379`, and `make` (`sudo apt install openjdk-21-jdk redis-server make`).
2. **Create the Python environment** (Python 3.11):
   ```bash
   uv venv .venv --python 3.11
   uv pip install -r requirements.lock
   source .venv/bin/activate
   ```
3. **Model:** Meta-Llama-3-8B-Instruct, loaded in 4-bit NF4. The default path is `~/librelog-repro/models/Meta-Llama-3-8B-Instruct`; set `LLM_MODEL_PATH` to use another.
4. **Data:** `make data` downloads Loghub-2.0 (Zenodo record 8275861, about 1 GB zipped, 14 GB unzipped) into `data/loghub2/` and checks every checksum.

## Running

| Command | What it does |
|---|---|
| `make llm-server` | Start the LLM server. Leave it running in its own terminal; loading takes 2–6 min |
| `make llm-test` | Send one LibreLog prompt to the server |
| `make llm-stats` | Show LLM-call counts per run |
| `make smoke` | End-to-end check: Spark reads Apache, Redis stores keys and claims, the server parses one line |
| `make preprocess` | Stage 1: Spark preprocessing of all 14 datasets into `data/preprocessed/` (Parquet, about 22 min) |
| `python scripts/diagnostics_d1d2.py` | D1/D2 length diagnostics on all 14 datasets (ground truth only, about 2 min) |

Without `make`, run the command shown for each target in the `Makefile`.

## Status

- **Stage 0 (setup):** done. Environment, LLM server, all 14 datasets, D1/D2 diagnostics and the smoke test.
- **Stage 1 (preprocessing on Spark):** done. `make preprocess` writes Parquet for all 14 datasets in about 22 minutes, validated against Loghub's ground truth (`results/preprocess/`).
- **Next:** Stage 2, the serial LibreLog baseline.
