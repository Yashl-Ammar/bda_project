#!/usr/bin/env bash
# Stage 3 jobs that need no LLM, run one after another, unattended.
#   cd ~/bda_project && setsid nohup bash scripts/stage3_queue.sh > runs/stage3.log 2>&1 &
# Every step resumes: rerunning skips rows/datasets that are already in the
# results CSVs. STEPS picks steps (default: tune grouping).
#   tune      LSH parameter sweep on the tuning datasets (BGL, HDFS)
#   grouping  measured grouping time per length bucket, all 14 datasets
#   quality   partition quality, all 14 datasets, frozen parameters
set -u
cd "$(dirname "$0")/.."
PY=.venv/bin/python
STEPS="${STEPS:-tune grouping}"
TAG="${TAG:-$(date +%F)}"
ALL="Apache Zookeeper Linux Proxifier OpenSSH HPC Hadoop HealthApp OpenStack Mac BGL HDFS Spark Thunderbird"
log() { echo "[$(date '+%F %T')] $*"; }

for step in $STEPS; do
  log "start $step (free: $(free -g | awk '/Mem/{print $7}') GB)"
  case $step in
    tune)     $PY scripts/tune_lsh.py BGL HDFS --P 8 \
                --out "results/partitioning/lsh_tuning_${TAG}.csv" ;;
    grouping) $PY scripts/bucket_grouping_time.py $ALL --P 4 8 12 --tag "$TAG" ;;
    quality)  $PY scripts/partition_quality.py $ALL --P 4 8 12 \
                --out "results/partitioning/partition_quality_${TAG}.csv" ;;
    *) log "unknown step $step"; continue ;;
  esac
  log "end $step exit=$?"
done
log "stage3 queue finished"
