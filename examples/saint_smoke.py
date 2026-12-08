#!/usr/bin/env python3
"""Integration test against real Saint + Docker and the cached ubuntu:24.04 image.

Build both debug binaries first. This creates and deletes one isolated sandbox.
"""
import importlib.util
import json
import pathlib
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

root = pathlib.Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("saint_worker", root / "examples/saint_worker.py")
worker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(worker)


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start(binary, db, port):
    proc = subprocess.Popen([str(binary), "serve", str(db), str(port)])
    base = f"http://127.0.0.1:{port}"
    for _ in range(100):
        try:
            worker.api(base, "/health")
            return proc, base
        except (OSError, urllib.error.URLError):
            if proc.poll() is not None:
                raise RuntimeError("service exited")
            time.sleep(0.05)
    proc.terminate()
    proc.wait()
    raise RuntimeError("service startup timed out")


with tempfile.TemporaryDirectory() as directory:
    directory = pathlib.Path(directory)
    processes = []
    sandbox_id = None
    try:
        proc, knight = start(root / "target/debug/knight-queue", directory / "knight.sqlite", port())
        processes.append(proc)
        proc, saint = start(root.parent / "saint/target/debug/saint", directory / "saint.sqlite", port())
        processes.append(proc)
        submission = {"id": "saint-rollout-smoke", "queue": "rollouts", "payload": {
            "image": "ubuntu:24.04", "command": ["sh", "-c", "sleep 11; echo rollout-ok"]}}
        worker.api(knight, "/tasks", submission)
        original_api = worker.api
        lost_completion = [False]

        def discard_completion_response(base, path, body=None):
            response = original_api(base, path, body)
            if base == knight and path.endswith("/complete") and not lost_completion[0]:
                lost_completion[0] = True
                raise ConnectionResetError("injected lost completion response")
            return response

        worker.api = discard_completion_response
        try:
            worker.work(knight, saint, "rollouts", "integration-worker")
        finally:
            worker.api = original_api
        assert lost_completion[0], "completion response loss was not exercised"
        task = worker.api(knight, "/tasks/saint-rollout-smoke")
        assert task["status"] == "completed", task
        assert task["result"]["operation"]["stdout"] == "rollout-ok\n", task
        assert task["observed_at_ms"] > task["available_at_ms"] + 10000
        sandbox_id = task["result"]["sandbox_id"]
        # An ambiguous downstream HTTP response can be retried with stable keys.
        sandbox = worker.api(saint, "/sandboxes", {"key": submission["id"], "backend": "container", "image": "ubuntu:24.04"})
        assert sandbox["id"] == sandbox_id
        operation = worker.api(saint, "/sandboxes/" + sandbox_id + "/exec", {
            "key": submission["id"], "command": submission["payload"]["command"]})
        assert operation["id"] == task["result"]["operation"]["id"]
        assert operation["state"] == "succeeded"
        assert worker.api(knight, "/tasks", submission)["status"] == "completed"
        print("Knight -> Saint -> real Docker execution, lease renewal, lost completion response, stable retries passed")
    finally:
        try:
            if len(processes) == 2 and processes[-1].poll() is None:
                # Also recover the created sandbox if the worker failed before completion.
                if sandbox_id is None:
                    sandboxes = worker.api(saint, "/sandboxes")
                    sandbox_id = next((s["id"] for s in sandboxes if s["spec"]["key"] == "saint-rollout-smoke"), None)
                if sandbox_id:
                    req = urllib.request.Request(saint + "/sandboxes/" + sandbox_id, method="DELETE")
                    with urllib.request.urlopen(req, timeout=5):
                        pass
                    for _ in range(100):
                        if worker.api(saint, "/sandboxes/" + sandbox_id)["state"] == "deleted":
                            break
                        time.sleep(0.1)
                    else:
                        raise RuntimeError("sandbox cleanup did not complete")
                    inspected = subprocess.run(["docker", "inspect", "--type", "container", "saint-" + sandbox_id], capture_output=True)
                    assert inspected.returncode != 0, "container remains after cleanup"
        finally:
            for proc in reversed(processes):
                if proc.poll() is None:
                    proc.send_signal(signal.SIGINT)
                    proc.wait(timeout=10)
