#!/usr/bin/env python3
"""Run one Knight task through Saint; standard-library-only API adapter.

Task payload: {"image": "alpine:3.21", "command": ["echo", "hello"]}.
Sandboxes are retained for inspection; explicitly delete them after collecting
artifacts. This example doesn't allocate GPUs; use Wizard for GPU allocation.
"""
import argparse
import json
import time
import urllib.request


def api(base, path, body=None):
    req = urllib.request.Request(base.rstrip("/") + path,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.load(response)


class LeaseLost(Exception):
    pass


class CompletionUncertain(Exception):
    pass


def complete_with_reconciliation(knight, path, auth, result):
    """A lost HTTP response is not evidence that the acknowledgement failed."""
    try:
        return api(knight, path + "/complete", {**auth, "result": result})
    except Exception as original:
        try:
            current = api(knight, path)
        except Exception as inspect_error:
            raise CompletionUncertain("Completion response lost and task cannot be inspected; reconcile before retrying") from inspect_error
        if current["status"] == "completed":
            if current["result"] != result:
                raise CompletionUncertain("Task completed with a different result; inspect ownership history") from original
            return current
        lease = current.get("lease")
        if current["status"] != "running" or not lease or lease["worker"] != auth["worker"] or lease["generation"] != auth["generation"]:
            raise LeaseLost("Completion was not accepted and this worker no longer owns the task") from original
        raise CompletionUncertain("Task still running after ambiguous completion; retry acknowledgement with the same result") from original


def work(knight, saint, queue, worker):
    task = api(knight, "/claims", {"queue": queue, "worker": worker, "lease_ms": 60000})
    if task is None:
        print("No eligible task")
        return
    task_id = task["request"]["id"]
    auth = {"worker": worker, "generation": task["lease"]["generation"]}
    path = "/tasks/" + task_id
    renewed = time.monotonic()

    def heartbeat(force=False):
        nonlocal renewed
        if force or time.monotonic() - renewed >= 10:
            try:
                api(knight, path + "/renew", {**auth, "lease_ms": 60000})
            except Exception as exc:
                raise LeaseLost("Cannot renew lease; stop issuing commands and reconcile") from exc
            renewed = time.monotonic()

    def wait(path, transient):
        while True:
            heartbeat()
            obj = api(saint, path)
            if obj["state"] not in transient:
                return obj
            time.sleep(0.25)

    try:
        payload = task["request"]["payload"]
        command = payload["command"]
        if not isinstance(command, list) or not command or not all(isinstance(x, str) for x in command):
            raise ValueError("payload.command must be a nonempty string array")
        # Stable keys survive Knight retries and ambiguous HTTP responses.
        heartbeat(force=True)
        sandbox = api(saint, "/sandboxes", {
            "key": task_id, "backend": "container", "image": payload["image"]})
        sandbox = wait("/sandboxes/" + sandbox["id"], {"pending"})
        if sandbox["state"] != "running":
            raise RuntimeError("Sandbox is not ready: " + json.dumps(sandbox))
        heartbeat(force=True)
        operation = api(saint, "/sandboxes/" + sandbox["id"] + "/exec", {
            "key": task_id, "command": command})
        operation = wait("/operations/" + operation["id"], {"pending", "running"})
        if operation["state"] != "succeeded":
            raise RuntimeError("Execution needs reconciliation: " + json.dumps(operation))
        heartbeat()
    except LeaseLost:
        raise
    except Exception as exc:
        # Lease fencing rejects this if ownership expired while handling failure.
        api(knight, path + "/fail", {**auth, "error": str(exc).encode()[:8192].decode(errors="replace")})
        raise
    # A lost completion response is ambiguous: GET the task before retrying work.
    result = {"sandbox_id": sandbox["id"], "operation": operation}
    completed = complete_with_reconciliation(knight, path, auth, result)
    print(json.dumps(completed, indent=2))
    return completed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--knight", default="http://127.0.0.1:7448")
    parser.add_argument("--saint", default="http://127.0.0.1:7400")
    parser.add_argument("--queue", default="rollouts")
    parser.add_argument("--worker", default="local-worker")
    args = parser.parse_args()
    work(args.knight, args.saint, args.queue, args.worker)
