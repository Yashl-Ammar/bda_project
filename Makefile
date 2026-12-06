# Short commands for the project. Run `make <target>` from ~/bda_project
# with the venv active (source .venv/bin/activate).
.RECIPEPREFIX = >
.PHONY: help llm-server llm-test llm-stats data smoke preprocess serial-small serial-rest partition-quality parallel-test

help:
> @echo "make llm-server   start the shared LLM server (leave it running in its own terminal)"
> @echo "make llm-test     send one LibreLog-style prompt to the server"
> @echo "make llm-stats    show LLM-call counts per run"
> @echo "make data         download Loghub-2.0 into data/loghub2 (links the 5 datasets we already have)"
> @echo "make smoke        end-to-end check: Spark reads Apache, Redis stores keys, the LLM server parses one line"
> @echo "make preprocess   Stage 1: Spark preprocessing of all 14 datasets into data/preprocessed (Parquet)"
> @echo "make serial-small Stage 2: serial LibreLog on the 5 small datasets (rerun to resume after a stop)"
> @echo "make serial-rest  Stage 2: serial LibreLog on the other 10 datasets, one process each (rerun to resume)"
> @echo "make partition-quality Stage 3: partition-quality report, no LLM (rerun to resume)"
> @echo "make parallel-test Stages 4-5: parallel methods with the ground-truth stand-in LLM (no GPU)"

llm-server:
> uvicorn llm_server.server:app --host 127.0.0.1 --port 8000 --workers 1

llm-test:
> python -m llm_server.client

llm-stats:
> @curl -s http://127.0.0.1:8000/stats | python -m json.tool

data:
> python scripts/download_loghub2.py

smoke:
> python scripts/smoke_test.py

preprocess:
> python scripts/preprocess.py

serial-small:
> python scripts/run_serial.py Apache Zookeeper Linux Proxifier Mac

serial-rest:
> bash scripts/run_serial_queue.sh OpenSSH HPC HDFS Spark BGL Hadoop HealthApp OpenStack Thunderbird Mac

partition-quality:
> python scripts/partition_quality.py Apache Zookeeper Linux Proxifier Mac OpenSSH HPC --P 4 8 12

parallel-test:
> python scripts/run_parallel.py Apache Zookeeper --methods single_private length_private length_live hash_private hash_live --P 4 --oracle --run oracle-test
