#!/usr/bin/env bash
# Supervisor for the unattended serial run: if the run stops before every
# dataset is finished (crash, out of memory, LLM server died), restart it.
# overnight.sh restarts the LLM server when needed, and every dataset resumes
# from its checkpoint, so a restart loses at most the group in progress.
#   cd ~/bda_project && setsid nohup bash scripts/keepalive.sh > runs/keepalive.log 2>&1 &
# This is the one command to start an unattended run; it calls overnight.sh,
# whose output goes to runs/overnight.log.
# Waits for an overnight.sh that is already running, then makes up to
# MAX_PASSES passes over the unfinished datasets.
DATASETS=${DATASETS:-"BGL Hadoop HealthApp OpenStack Mac Spark Thunderbird"}
MAX_PASSES=${MAX_PASSES:-5}
RUN=${RUN:-serial-seed42}
cd "$(dirname "$0")/.."
ts() { date '+%F %T'; }

while pgrep -f "bash scripts/overnight.sh" > /dev/null; do sleep 60; done
echo "[$(ts)] no overnight.sh running; checking datasets"

for pass in $(seq 1 "$MAX_PASSES"); do
  remaining=""
  for d in $DATASETS; do
    [ -f "runs/serial/$RUN/$d/run_stats.json" ] || remaining="$remaining $d"
  done
  if [ -z "$remaining" ]; then
    echo "[$(ts)] all datasets finished"; exit 0
  fi
  echo "[$(ts)] pass $pass/$MAX_PASSES, unfinished:$remaining"
  DATASETS="$remaining" bash scripts/overnight.sh >> runs/overnight.log 2>&1
  sleep 60
done
echo "[$(ts)] gave up after $MAX_PASSES passes; see runs/overnight.log"
