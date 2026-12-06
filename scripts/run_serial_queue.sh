#!/usr/bin/env bash
# Run serial LibreLog on several datasets, one process per dataset.
#   bash scripts/run_serial_queue.sh OpenSSH HPC HDFS ...
# A dataset that fails (e.g. out of memory) is logged and the queue moves on.
# Peak memory per dataset is recorded by /usr/bin/time in runs/serial/<run>/<System>.time.
# Resume: run the same command again; finished datasets are skipped and an
# unfinished one continues from its last checkpoint.
RUN=${RUN:-serial-seed42}
cd "$(dirname "$0")/.."
mkdir -p "runs/serial/$RUN"
for d in "$@"; do
  echo "[$(date +%F' '%T)] start $d"
  /usr/bin/time -v -o "runs/serial/$RUN/$d.time" \
    .venv/bin/python -u scripts/run_serial.py --run "$RUN" "$d"
  rc=$?
  peak=$(grep "Maximum resident" "runs/serial/$RUN/$d.time" | awk '{printf "%.2f GB", $NF/1048576}')
  echo "[$(date +%F' '%T)] end $d exit=$rc peak_rss=$peak"
done
echo "[$(date +%F' '%T)] queue finished"
