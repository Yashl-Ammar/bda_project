"""Create a local SparkSession with the memory limits this machine needs."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession


def get_spark(cfg: dict, app_name: str = "bda") -> SparkSession:
    s = cfg["spark"]
    os.environ.setdefault("SPARK_LOCAL_IP", s["local_ip"])
    # Python workers must use the venv's Python, not the system one (3.14 on this
    # machine): PySpark refuses to run when driver and worker versions differ.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    spark = (
        SparkSession.builder.appName(app_name)
        .master(s["master"])
        .config("spark.driver.memory", s["driver_memory"])
        .config("spark.driver.host", s["local_ip"])
        .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
