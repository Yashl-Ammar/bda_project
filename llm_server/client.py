"""
Small HTTP client for the shared LLM server.

Use one LLMClient per Spark partition: create it inside the function passed to
mapPartitions (a requests.Session cannot be pickled and shipped to workers).

    client = LLMClient(run_id="redis-lsh", client_id=f"partition-{pid}")
    text = client.generate(messages=messages, call_kind="first")

Run this file directly for a smoke test:
    python -m llm_server.client
"""

from __future__ import annotations

import os
import time
from typing import Optional

import requests

DEFAULT_URL = os.environ.get("LLM_SERVER_URL", "http://127.0.0.1:8000")


class LLMServerOOM(RuntimeError):
    """The server ran out of GPU memory for this prompt.

    LibreLog handles this by sampling fewer logs into the prompt and calling
    again; the parser catches this exception to do the same.
    """


class LLMClient:
    def __init__(self, url: str = DEFAULT_URL, run_id: str = "default",
                 client_id: str = "driver", timeout: float = 900.0,
                 connect_retries: int = 5):
        self.url = url.rstrip("/")
        self.run_id = run_id
        self.client_id = client_id
        self.timeout = timeout              # long: requests may queue behind others
        self.connect_retries = connect_retries
        self.session = requests.Session()

    def generate(self, messages: Optional[list[dict]] = None,
                 prompt: Optional[str] = None, call_kind: str = "other",
                 max_new_tokens: int = 1024) -> str:
        payload = {"messages": messages, "prompt": prompt,
                   "max_new_tokens": max_new_tokens, "call_kind": call_kind,
                   "run_id": self.run_id, "client_id": self.client_id}
        for attempt in range(self.connect_retries):
            try:
                r = self.session.post(f"{self.url}/generate", json=payload,
                                      timeout=self.timeout)
                break
            except requests.ConnectionError:
                if attempt == self.connect_retries - 1:
                    raise
                time.sleep(2 ** attempt)    # server restarting or busy accepting
        if r.status_code == 507:
            raise LLMServerOOM(r.text)
        r.raise_for_status()
        return r.json()["text"]

    def health(self) -> dict:
        return self.session.get(f"{self.url}/health", timeout=10).json()

    def stats(self, run_id: Optional[str] = None) -> dict:
        params = {"run_id": run_id} if run_id else None
        return self.session.get(f"{self.url}/stats", params=params, timeout=10).json()

    def reset_stats(self, run_id: Optional[str] = None) -> dict:
        params = {"run_id": run_id} if run_id else None
        return self.session.post(f"{self.url}/stats/reset", params=params, timeout=10).json()


# --------------------------------------------------------------------------- #
# Smoke test: LibreLog's own prompt (llama_parser.generate_prompt_with_log_list)
# --------------------------------------------------------------------------- #
LIBRELOG_SYSTEM = (
    "You will be provided with a list of logs. You must identify and abstract all "
    "the dynamic variables in logs with ‘<*>‘ and output ONE static log template "
    "that matches all the logs. Print the input logs’ template delimited by backticks"
)


def librelog_messages(log_list: list[str]) -> list[dict]:
    return [
        {"role": "system", "content": LIBRELOG_SYSTEM},
        {"role": "user", "content": 'Log list: ["try to connected to host: 172.16.254.1, finished.", "try to connected to host: 173.16.254.2, finished."]'},
        {"role": "assistant", "content": "`try to connected to host: <*>, finished.`"},
        {"role": "user", "content": f"Log list: {log_list}"},
    ]


if __name__ == "__main__":
    c = LLMClient(run_id="smoke-test", client_id="cli")
    print("health:", c.health())
    c.reset_stats("smoke-test")
    logs = [
        "PacketResponder 1 for block blk_38865049064139660 terminating",
        "PacketResponder 0 for block blk_-6952295868487656571 terminating",
        "PacketResponder 2 for block blk_7128370237687728475 terminating",
    ]
    t0 = time.time()
    out = c.generate(messages=librelog_messages(logs), call_kind="first")
    print(f"response ({time.time() - t0:.2f}s): {out!r}")
    print("stats:", c.stats("smoke-test"))
