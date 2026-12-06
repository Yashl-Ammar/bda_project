# Smoke test results

## smoke_2026-12-06.json — passed

- **Command:** `python scripts/smoke_test.py` (`make smoke`), dataset Apache.
- **Code:** the JSON records `6f54a6c-dirty`, because the smoke test ran just before its own code was committed. The code that produced it is the commit that adds `scripts/smoke_test.py` and `pipeline/`.
- **Hardware:** RTX 3070 8 GB, WSL2 with 12 GB RAM, Spark `local[6]` with 4 GB driver memory.
- **Spark 4.3.0:**
  - 51,978 lines in both `Apache_full.log` and the ground-truth CSV, so they line up.
  - A MapReduce word count over `Content` ran.
  - Took 4.5 s.
- **Redis 8.0.5:**
  - set/get worked in a fresh run namespace.
  - Atomic claim: the first claimer won and the second was refused. TTL 600 s.
  - Namespace cleared afterwards.
- **LLM server:**
  - Parsed `LDAP: Built with OpenLDAP LDAP SDK` into the same text as its template (no variables).
  - One first call was counted, with 136 prompt and 10 output tokens.
  - 8.6 s, because it was the first call after the model loaded (GPU warm-up).
- **Issue found and fixed:** Spark started its Python workers with the system Python 3.14 instead of the venv's 3.11 (`PYTHON_VERSION_MISMATCH`). `pipeline/spark.py` now sets `PYSPARK_PYTHON` to the venv's interpreter.
