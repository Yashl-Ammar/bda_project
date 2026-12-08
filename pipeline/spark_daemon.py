"""
PySpark worker daemon that imports LibreLog once, before forking workers.

Spark starts Python workers by forking them from a daemon process. With the
default daemon, every worker imports LibreLog's evaluator (torch,
transformers) itself: about 370 MB of private memory each, ~3 GB for P = 8.
This daemon does the import first, so forked workers share those pages
(copy-on-write). Nothing about what the workers compute changes; CUDA is
never initialised here (the LLM runs in llm_server).

Enabled by pipeline.spark.get_spark(cfg, ..., preload_librelog=True), which sets
spark.python.daemon.module = pipeline.spark_daemon.
"""

from pipeline.librelog_bridge import import_librelog

import_librelog()

from pyspark import daemon  # noqa: E402

if __name__ == "__main__":
    daemon.manager()
