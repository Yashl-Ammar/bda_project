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
| `configs/default.yaml` | Settings shared by every method (paths, Spark, Redis, LLM, LibreLog parameters, frozen LSH and reconciliation thresholds). Kept fixed for fair comparisons |
| `pipeline/` | Spark session, preprocessing, partitioners (`partitioning.py`), parallel LibreLog (`parallel.py`), Redis template store (`store.py`), reconciliation (`reconcile.py`), scoring, checkpoint helpers (`durable.py`), bridge to LibreLog's code |
| `llm_server/` | Shared LLM server (FastAPI, Llama-3-8B-Instruct 4-bit, one request at a time) and its client |
| `scripts/` | Entry points: download, diagnostics, preprocessing, serial and parallel runs, partition quality, LSH and reconciliation tuning, experiment queue, report builder |
| `plans/` | Experiment plans run by `scripts/experiments.sh`, one `run_parallel.py` call per line |
| `results/` | Every result used in the report, one folder per experiment, each with a `NOTES.md` (command, commit, hardware). See `results/README.md` |
| `results/report/` | Report tables (Markdown + CSV) and figures, rebuilt from `results/` by `scripts/make_report.py` |
| `DEVIATIONS.md` | Every change to how LibreLog runs (D1 to D8) |
| `STATUS.md` | One-page project status and key results |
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
| `make smoke` | End-to-end check: Spark reads Apache, Redis stores keys and claims, the server parses one line |
| `make preprocess` | Spark preprocessing of all 14 datasets into `data/preprocessed/` (Parquet partitioned by length, plus the MapReduce token count; about 22 min) |
| `make serial-small`, `make serial-rest` | Serial LibreLog baseline (LibreLog's own code, unchanged) |
| `make partition-quality` | Template split rate and balance of each partitioner, from ground truth (no LLM) |
| `python scripts/run_parallel.py <datasets> --methods <methods> --P 8` | Parallel LibreLog. Methods are `<single\|length\|hash\|random_split\|lsh>_<private\|live\|rounds>`, plus `length_exact`; add `_rec` for reconciliation. `--oracle` replaces the LLM with a ground-truth stand-in (no GPU) to count calls |
| `setsid nohup bash scripts/experiments.sh plans/<plan>.txt > runs/experiments.log 2>&1 &` | Run a whole plan unattended, with retries |
| `python scripts/make_report.py` | Rebuild every report table and figure into `results/report/<timestamp>/` |

Every long job saves a checkpoint after each group and resumes when rerun with the same command. Without `make`, run the command shown for each target in the `Makefile`.

## Key results

Full tables: `results/report/2026-12-13_1238/README.md`; notes per experiment in `results/*/NOTES.md`.

- **Length partitioning keeps LibreLog exact:** `length_private` and `length_exact` make serial LibreLog's LLM calls and scores exactly.
- **Sharing removes the cost of a poor split:** with hash partitioning, live Redis sharing cuts first LLM calls from 24,341 to 10,868 over 14 datasets (oracle LLM), and keeps the overhead near 2× serial from 2 to 12 workers, where private caches reach 7.5×.
- **Final system `length_live_rec`** (length partitions, live sharing, reconciliation) matches or beats serial LibreLog's GA on all 8 medium and large datasets with the same LLM calls (HDFS 82.3 → 100.0, Thunderbird 65.9 → 82.6). Most of the accuracy gain comes from reconciliation.
- **Live sharing is stable:** over 3 runs, call counts differed by at most 2 (2.5%).
- **LSH splitting of large buckets** gave no speed-up on one GPU and lost accuracy on 3 datasets (reported as a negative result).

## Status

All stages are complete (experiments finished 2026-12-13). See `STATUS.md`.
