#!/usr/bin/env python3
"""Register (or update) the Debezium PostgreSQL connector via Kafka Connect REST.

Idempotent: safe to run repeatedly and from Compose / Makefile / CI.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

CONNECT_URL = os.getenv("CONNECT_URL", "http://kafka-connect:8083")
CONFIG_PATH = os.getenv("DEBEZIUM_CONNECTOR_CFG", "/app/configs/debezium/postgres-connector.json")


def request(method: str, path: str, body: dict | None = None) -> tuple[int, str]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        CONNECT_URL + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def wait_ready(timeout: int = 180) -> None:
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            status, text = request("GET", "/connectors")
            if status == 200:
                print(f"Kafka Connect ready at {CONNECT_URL} (connectors={text})", flush=True)
                return
            last = f"HTTP {status}: {text[:200]}"
        except Exception as exc:  # noqa: BLE001
            last = str(exc)
        time.sleep(2)
    raise SystemExit(f"Kafka Connect not ready after {timeout}s: {last}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default=CONFIG_PATH)
    parser.add_argument("--wait", type=int, default=180)
    args = parser.parse_args()
    with open(args.config, encoding="utf-8") as fh:
        payload = json.load(fh)
    name = payload["name"]
    config = payload["config"]
    wait_ready(args.wait)

    status, text = request("GET", f"/connectors/{name}")
    if status == 200:
        status, text = request("PUT", f"/connectors/{name}/config", config)
        print(f"updated connector {name}: HTTP {status} {text[:300]}", flush=True)
    else:
        status, text = request("POST", "/connectors", payload)
        print(f"created connector {name}: HTTP {status} {text[:300]}", flush=True)
    if status not in (200, 201):
        return 1
    # Wait briefly for RUNNING state.
    deadline = time.time() + 120
    while time.time() < deadline:
        status, text = request("GET", f"/connectors/{name}/status")
        if status == 200:
            data = json.loads(text)
            state = data.get("connector", {}).get("state")
            task_states = [t.get("state") for t in data.get("tasks", [])]
            print(f"connector={name} state={state} tasks={task_states}", flush=True)
            if state == "RUNNING" and task_states and all(s == "RUNNING" for s in task_states):
                return 0
            if state == "FAILED" or any(s == "FAILED" for s in task_states):
                print(text, file=sys.stderr)
                return 1
        time.sleep(2)
    print("connector did not reach RUNNING in time", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
