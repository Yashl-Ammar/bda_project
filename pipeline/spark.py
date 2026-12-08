"""Create a local SparkSession with the memory limits this machine needs."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def get_spark(cfg: dict, app_name: str = "bda", preload_librelog: bool = False) -> SparkSession:
    s = cfg["spark"]
    os.environ.setdefault("SPARK_LOCAL_IP", s["local_ip"])
    # Python workers must use the venv's Python, not the system one (3.14 on this
    # machine): PySpark refuses to run when driver and worker versions differ.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    # Workers must be able to import this project's packages (pipeline, llm_server).
    root = str(Path(__file__).resolve().parent.parent)
    paths = [p for p in os.environ.get("PYTHONPATH", "").split(os.pathsep) if p]
    if root not in paths:
        os.environ["PYTHONPATH"] = os.pathsep.join([root, *paths])
    builder = SparkSession.builder
    if preload_librelog:   # workers forked after LibreLog's imports share them (pipeline/spark_daemon.py)
        builder = builder.config("spark.python.daemon.module", "pipeline.spark_daemon")
    spark = (
        builder.appName(app_name)
        .master(s["master"])
        .config("spark.driver.memory", s["driver_memory"])
        .config("spark.driver.host", s["local_ip"])
        .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
