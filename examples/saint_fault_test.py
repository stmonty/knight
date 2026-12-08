#!/usr/bin/env python3
"""Crash Saint after a visible command side effect, then reclaim its Knight task.

Requires both debug binaries, Docker, and cached ubuntu:24.04. Asserts unknown
execution is not replayed, stale task completion is rejected, and cleanup removes
this test's container. This cannot establish exactly-once external side effects.
"""
import importlib.util
import pathlib
import subprocess
import tempfile
import time
import urllib.request

root = pathlib.Path(__file__).resolve().parents[1]


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


harness = load("fault_test", root / "examples/fault_test.py")
worker = load("saint_worker", root / "examples/saint_worker.py")


def poll(base, path, state, deadline):
    while time.monotonic() < deadline:
        obj = harness.require(base, path)
        if obj["state"] == state:
            return obj
        if obj["state"] in {"failed", "deleted", "unknown"} and obj["state"] != state:
            raise AssertionError(obj)
        time.sleep(0.05)
    raise TimeoutError((path, state))


def main():
    deadline = time.monotonic() + 40
    processes = []
    sandbox_id = None
    saint = None
    with tempfile.TemporaryDirectory(prefix="knight-saint-fault-") as directory:
        directory = pathlib.Path(directory)
        try:
            proc, knight = harness.start(root / "target/debug/knight-queue", directory / "knight.sqlite", harness.available_port(), deadline)
            processes.append(proc)
            saint_port = harness.available_port()
            saint_db = directory / "saint.sqlite"
            proc, saint = harness.start(root.parent / "saint/target/debug/saint", saint_db, saint_port, deadline)
            processes.append(proc)
            task_id = "rollout-unknown-execution"
            command = ["sh", "-c", "echo executed >> /tmp/knight-fault-count; sleep 3; cat /tmp/knight-fault-count"]
            sandbox = harness.require(saint, "/sandboxes", {"key": task_id, "backend": "container", "image": "ubuntu:24.04"})
            sandbox_id = sandbox["id"]
            poll(saint, "/sandboxes/" + sandbox_id, "running", deadline)
            harness.require(knight, "/tasks", {"id": task_id, "queue": "rollouts", "max_attempts": 2, "retry_delay_ms": 0,
                "payload": {"image": "ubuntu:24.04", "command": command}})
            task = harness.require(knight, "/claims", {"queue": "rollouts", "worker": "old-worker", "lease_ms": 1500})
            operation = harness.require(saint, "/sandboxes/" + sandbox_id + "/exec", {"key": task_id, "command": command})
            poll(saint, "/operations/" + operation["id"], "running", deadline)
            # Ensure the operation crossed the external-side-effect boundary before
            # crashing its owner. The command cannot safely be replayed now.
            while time.monotonic() < deadline:
                observed = subprocess.run(["docker", "exec", "saint-" + sandbox_id, "cat", "/tmp/knight-fault-count"], capture_output=True, text=True, timeout=3)
                if observed.returncode == 0 and observed.stdout == "executed\n":
                    break
                time.sleep(0.02)
            else:
                raise TimeoutError("command never produced its side effect")
            processes[-1].kill()
            processes[-1].wait(timeout=2)
            proc, saint = harness.start(root.parent / "saint/target/debug/saint", saint_db, saint_port, deadline)
            processes[-1] = proc
            recovered = poll(saint, "/operations/" + operation["id"], "unknown", deadline)
            assert recovered["id"] == operation["id"]
            while time.time() * 1000 <= task["lease"]["expires_at_ms"]:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Knight lease did not expire")
                time.sleep(0.01)
            try:
                worker.work(knight, saint, "rollouts", "replacement-worker")
            except RuntimeError as error:
                assert "Execution needs reconciliation" in str(error), error
            else:
                raise AssertionError("unknown execution was reported successful")
            status, _ = harness.request(knight, "/tasks/" + task_id + "/complete", {
                "worker": "old-worker", "generation": 1, "result": "stale result"})
            assert status == 409, status
            final = harness.require(knight, "/tasks/" + task_id)
            assert final["status"] == "failed" and final["attempts"] == 2, final
            same = harness.require(saint, "/sandboxes/" + sandbox_id + "/exec", {"key": task_id, "command": command})
            assert same["id"] == operation["id"] and same["state"] == "unknown", same
            observed = subprocess.run(["docker", "exec", "saint-" + sandbox_id, "cat", "/tmp/knight-fault-count"], capture_output=True, text=True, timeout=3)
            assert observed.returncode == 0 and observed.stdout == "executed\n", observed
            print("PASS: Saint crash -> unknown execution -> Knight lease takeover; no replay, stale result rejected")
        finally:
            try:
                if sandbox_id:
                    try:
                        req = urllib.request.Request(saint + "/sandboxes/" + sandbox_id, method="DELETE")
                        with urllib.request.urlopen(req, timeout=2):
                            pass
                        poll(saint, "/sandboxes/" + sandbox_id, "deleted", time.monotonic()+8)
                    except Exception:
                        # Cleanup only this test's exact container if the test daemon died.
                        subprocess.run(["docker", "rm", "--force", "saint-" + sandbox_id], capture_output=True, timeout=5)
                    inspected = subprocess.run(["docker", "inspect", "--type", "container", "saint-" + sandbox_id], capture_output=True, timeout=3)
                    assert inspected.returncode != 0, "test container remains"
            finally:
                for proc in reversed(processes):
                    if proc.poll() is None:
                        proc.kill()
                        proc.wait(timeout=3)


if __name__ == "__main__":
    main()
