#!/usr/bin/env python3
"""Exercise the real HTTP API and database recovery using only Python's stdlib."""
import json
import pathlib
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

binary = pathlib.Path(__file__).resolve().parents[1] / "target/debug/knight-queue"
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
base = f"http://127.0.0.1:{port}"


def request(path, body=None):
    req = urllib.request.Request(base + path,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.load(response)


def start(db):
    proc = subprocess.Popen([str(binary), "serve", str(db), str(port)])
    for _ in range(100):
        try:
            request("/health")
            return proc
        except (OSError, urllib.error.URLError):
            if proc.poll() is not None:
                raise RuntimeError("server exited")
            time.sleep(0.02)
    proc.terminate()
    proc.wait()
    raise RuntimeError("server did not start")


def stop(proc):
    proc.terminate()
    proc.wait(timeout=5)


with tempfile.TemporaryDirectory() as directory:
    db = pathlib.Path(directory) / "queue.sqlite"
    proc = start(db)
    try:
        submitted = {"id": "rollout-1", "queue": "rollouts", "payload": {"prompt": "hello"}}
        request("/tasks", submitted)
        for body, status in [
            ({"id": "too-large", "queue": "rollouts", "payload": "x" * 300000}, 400),
            ({"id": "body-too-large", "queue": "rollouts", "payload": "x" * 1100000}, 413),
        ]:
            try:
                request("/tasks", body)
                raise AssertionError("oversized request was accepted")
            except urllib.error.HTTPError as exc:
                assert exc.code == status, (exc.code, status)
        task = request("/claims", {"queue": "rollouts", "worker": "worker-1", "lease_ms": 60000})
        assert task["lease"]["generation"] == 1
        assert request("/tasks", submitted)["status"] == "running"
        stop(proc)
        proc = start(db)
        assert request("/tasks/rollout-1")["status"] == "running"
        request("/tasks/rollout-1/renew", {"worker": "worker-1", "generation": 1, "lease_ms": 60000})
        request("/tasks/rollout-1/complete", {"worker": "worker-1", "generation": 1, "result": {"artifact": "rollout.json"}})
        try:
            request("/tasks/rollout-1/complete", {"worker": "worker-1", "generation": 1, "result": "different"})
            raise AssertionError("duplicate completion overwrote result")
        except urllib.error.HTTPError as exc:
            assert exc.code == 409
        stop(proc)
        proc = start(db)
        assert request("/tasks/rollout-1")["result"] == {"artifact": "rollout.json"}
        assert request("/claims", {"queue": "rollouts", "worker": "worker-1", "lease_ms": 60000}) is None
        print("HTTP submission, claims, renewal, completion, and restart recovery passed")
    finally:
        if proc.poll() is None:
            stop(proc)
