#!/usr/bin/env bash
# Unattended experiment queue for Stages 4-5 (run_parallel.py), with retries.
#
#   cd ~/bda_project && setsid nohup bash scripts/experiments.sh plans/<plan>.txt > runs/experiments.log 2>&1 &
#
# A plan file has one run_parallel.py command line per line (without the
# "python scripts/run_parallel.py" prefix); '#' starts a comment. Lines run in
# order, highest priority first. Every line resumes: finished runs are
# skipped, unfinished ones continue from their checkpoints. The whole plan is
# passed over up to PASSES times (default 5), so a crash or a killed process
# only costs the group in progress. Lines without --oracle need the LLM
# server: it is started if /health does not answer.
set -u
cd "$(dirname "$0")/.."
PLAN="${1:?usage: experiments.sh <plan file>}"
PASSES="${PASSES:-5}"
PY=.venv/bin/python
LOG_DIR="runs/experiments/$(basename "$PLAN" .txt)"   # one folder per plan
mkdir -p "$LOG_DIR"
log() { echo "[$(date '+%F %T')] $*"; }

server_ok() { curl -sf -m 5 http://127.0.0.1:8000/health >/dev/null 2>&1; }
ensure_server() {
  server_ok && return 0
  log "starting LLM server"
  setsid nohup .venv/bin/uvicorn llm_server.server:app --host 127.0.0.1 --port 8000 --workers 1 \
    >> runs/llm_server.log 2>&1 < /dev/null &
  for _ in $(seq 1 90); do sleep 10; server_ok && { log "LLM server ready"; return 0; }; done
  log "LLM server did not start in 15 min"; return 1
}

# system-wide available RAM every 30 s (Spark workers and the JVM are separate processes)
( while true; do echo "$(date '+%F %T') avail_mb=$(free -m | awk '/Mem/{print $7}') swap_used_mb=$(free -m | awk '/Swap/{print $3}')"; sleep 30; done ) \
  >> "$LOG_DIR/mem.log" 2>&1 &
MEM_PID=$!
trap 'kill $MEM_PID 2>/dev/null' EXIT

for pass in $(seq 1 "$PASSES"); do
  failed=0
  n=0
  while IFS= read -r line || [ -n "$line" ]; do
    line="${line%%#*}"; line="$(echo "$line" | xargs)"
    [ -z "$line" ] && continue
    n=$((n + 1))
    if [[ " $line " != *" --oracle "* ]]; then ensure_server || { failed=1; continue; }; fi
    log "pass $pass line $n start: $line (free RAM $(free -g | awk '/Mem/{print $7}') GB)"
    # shellcheck disable=SC2086
    /usr/bin/time -v -o "$LOG_DIR/line$n.time" $PY -u scripts/run_parallel.py $line \
      >> "$LOG_DIR/line$n.log" 2>&1 < /dev/null
    rc=$?
    grep -a "^\[" "$LOG_DIR/line$n.log" | tail -n 3
    log "pass $pass line $n end exit=$rc peak_rss=$(awk '/Maximum resident/{printf "%.2f GB", $6/1048576}' "$LOG_DIR/line$n.time")"
    [ $rc -ne 0 ] && failed=1
  done < "$PLAN"
  if [ $failed -eq 0 ]; then log "plan finished (pass $pass)"; exit 0; fi
  log "pass $pass had failures; retrying in 60 s"
  sleep 60
done
log "giving up after $PASSES passes"
