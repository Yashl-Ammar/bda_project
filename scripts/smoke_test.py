"""
End-to-end smoke test for Stage 0: Spark reads a dataset, Redis stores keys
(including an atomic claim), and the LLM server parses one log line.

Needs Redis running (system service) and the LLM server started
(`make llm-server`). Writes results/smoke_test/smoke_<date>.json.

    python scripts/smoke_test.py            # uses Apache
    python scripts/smoke_test.py Zookeeper
"""

from __future__ import annotations

import json
import sys
import time
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from llm_server.client import LLMClient, librelog_messages  # noqa: E402
from pipeline.config import dataset_files, git_commit, load_config  # noqa: E402
from pipeline.spark import get_spark  # noqa: E402
from pipeline.store import RunStore  # noqa: E402


def check_spark(cfg: dict, system: str) -> dict:
    f = dataset_files(cfg, system)
    spark = get_spark(cfg, "smoke-test")
    t0 = time.time()
    raw_lines = spark.read.text(str(f["log"])).count()
    df = (spark.read.option("header", True).option("multiLine", True).option("escape", '"')
          .csv(str(f["structured"])))
    rows = df.count()
    # MapReduce word count on the message text (the technique Stage 1 uses)
    top = (df.select("Content").rdd
           .flatMap(lambda r: (r[0] or "").split())
           .map(lambda t: (t, 1))
           .reduceByKey(lambda a, b: a + b)
           .takeOrdered(5, key=lambda kv: -kv[1]))
    first = df.select("Content").first()[0]
    out = {
        "ok": raw_lines == rows and rows > 0,
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "raw_log_lines": raw_lines,
        "structured_rows": rows,
        "top_tokens": top,
        "first_content": first,
        "seconds": round(time.time() - t0, 2),
    }
    spark.stop()
    return out


def check_redis(cfg: dict) -> dict:
    run_id = "smoke-" + datetime.now().strftime("%Y%m%d-%H%M%S")
    s = RunStore(cfg, run_id)
    t0 = time.time()
    s.r.set(s.key("template", "demo"), "PacketResponder <*> for block <*> terminating")
    value = s.r.get(s.key("template", "demo"))
    first_claim = s.claim("group-1", "partition-0")
    second_claim = s.claim("group-1", "partition-1")   # must fail: already claimed
    owner = s.r.get(s.key("claim", "group-1"))
    ttl = s.r.ttl(s.key("claim", "group-1"))
    deleted = s.clear()
    return {
        "ok": value is not None and first_claim and not second_claim
              and owner == "partition-0" and deleted == 2,
        "namespace": s.ns,
        "redis_version": s.r.info("server")["redis_version"],
        "set_get": value,
        "first_claim": first_claim,
        "second_claim": second_claim,
        "claim_owner": owner,
        "claim_ttl_s": ttl,
        "keys_deleted": deleted,
        "seconds": round(time.time() - t0, 4),
    }


def check_llm(cfg: dict, line: str) -> dict:
    c = LLMClient(url=cfg["llm"]["url"], run_id="smoke-test", client_id="smoke",
                  timeout=cfg["llm"]["timeout_s"])
    health = c.health()
    c.reset_stats("smoke-test")
    t0 = time.time()
    text = c.generate(messages=librelog_messages([line]), call_kind="first")
    stats = c.stats("smoke-test")["smoke-test"]
    return {
        "ok": bool(text.strip()) and stats.get("calls_first") == 1,
        "gpu": health.get("gpu"),
        "log_line": line,
        "response": text,
        "client_seconds": round(time.time() - t0, 2),
        "server_stats": stats,
    }


def run(name: str, fn, *args) -> dict:
    try:
        res = fn(*args)
    except Exception as e:  # report every check, even if one fails
        res = {"ok": False, "error": f"{type(e).__name__}: {e}"}
    print(f"[{'PASS' if res['ok'] else 'FAIL'}] {name}")
    for k, v in res.items():
        if k != "ok":
            print(f"    {k}: {v}")
    return res


def main(system: str) -> int:
    cfg = load_config()
    result = {"date": datetime.now().isoformat(timespec="seconds"), "commit": git_commit(),
              "dataset": system}
    result["spark"] = run("Spark reads the dataset (+ word count)", check_spark, cfg, system)
    result["redis"] = run("Redis stores keys and claims atomically", check_redis, cfg)
    line = result["spark"].get("first_content") or \
        "workerEnv.init() ok /etc/httpd/conf/workers2.properties"
    result["llm"] = run("LLM server parses one line", check_llm, cfg, line)
    result["ok"] = all(result[k]["ok"] for k in ("spark", "redis", "llm"))

    out = cfg["paths"]["results"] / "smoke_test"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"smoke_{date.today().isoformat()}.json"
    n = 2
    while path.exists():  # never overwrite an earlier result
        path = out / f"smoke_{date.today().isoformat()}_{n}.json"
        n += 1
    path.write_text(json.dumps(result, indent=2, default=str) + "\n")
    print(f"\n{'SMOKE TEST PASSED' if result['ok'] else 'SMOKE TEST FAILED'}  ->  {path}")
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "Apache"))
