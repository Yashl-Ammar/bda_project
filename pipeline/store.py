"""
Redis access with one key namespace per run, so runs never see each other's
templates (fairness rule: fresh Redis namespace per run).

Keys look like  <prefix>:<run_id>:<kind>:<key>, for example
bda:lsh_live-HDFS-20261206:claim:<group key>.
"""

from __future__ import annotations

import redis


class RunStore:
    def __init__(self, cfg: dict, run_id: str):
        r = cfg["redis"]
        self.r = redis.Redis(host=r["host"], port=r["port"], db=r["db"], decode_responses=True)
        self.ns = f"{r['key_prefix']}:{run_id}"
        self.claim_ttl = r["claim_ttl_s"]

    def key(self, kind: str, key: str) -> str:
        return f"{self.ns}:{kind}:{key}"

    def claim(self, key: str, owner: str) -> bool:
        """Atomically claim a key; True only for the first claimer. Expires after claim_ttl_s."""
        return bool(self.r.set(self.key("claim", key), owner, nx=True, ex=self.claim_ttl))

    def clear(self) -> int:
        """Delete every key of this run's namespace; returns how many were deleted."""
        n = 0
        for k in self.r.scan_iter(f"{self.ns}:*", count=1000):
            n += self.r.delete(k)
        return n
