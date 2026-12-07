#!/usr/bin/env bash
# Unattended run of the remaining serial LibreLog datasets.
# Starts the LLM server if it is not running, waits until it is ready, then
# runs the datasets one by one (each resumes from its checkpoint if it was
# interrupted before; finished ones are skipped).
#
# Start it from your own WSL terminal (not through Claude Code), detached so
# it survives closing the terminal:
#   cd ~/bda_project && setsid nohup bash scripts/overnight.sh > runs/overnight.log 2>&1 &
# Check progress:
#   tail -n 20 runs/overnight.log
# Order: medium datasets first (they fit in RAM), Mac (long, small), then the
# two 16M-line datasets that need swap.
DATASETS=${DATASETS:-"BGL Hadoop HealthApp OpenStack Mac Spark Thunderbird"}
cd "$(dirname "$0")/.."
ts() { date '+%F %T'; }

if ! curl -sf http://127.0.0.1:8000/health | grep -q '"ok"'; then
  echo "[$(ts)] starting LLM server"
  nohup .venv/bin/uvicorn llm_server.server:app --host 127.0.0.1 --port 8000 --workers 1 \
    > runs/llm_server.log 2>&1 &
  for i in $(seq 1 180); do                       # wait up to 15 min
    curl -sf http://127.0.0.1:8000/health | grep -q '"ok"' && break
    sleep 5
  done
fi
if ! curl -sf http://127.0.0.1:8000/health | grep -q '"ok"'; then
  echo "[$(ts)] LLM server did not become ready; see runs/llm_server.log"; exit 1
fi
echo "[$(ts)] LLM server ready"
bash scripts/run_serial_queue.sh $DATASETS
echo "[$(ts)] overnight run finished"
