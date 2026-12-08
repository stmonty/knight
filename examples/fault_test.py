#!/usr/bin/env python3
"""Bounded real-HTTP worker takeover test; requires only Knight and Python stdlib.

Kill/restart the daemon with active leases, reclaim work, race stale and current
acknowledgements, then reconcile deliberately discarded completion responses.
This measures a local fault scenario, not production throughput or exactly-once
external effects. No application code or external infrastructure is executed.
"""
import argparse
import concurrent.futures
import json
import pathlib
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request


def request(base, path, body=None):
    req = urllib.request.Request(base + path,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=2) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def require(base, path, body=None):
    status, value = request(base, path, body)
    if not 200 <= status < 300:
        raise AssertionError((path, status, value))
    return value


def available_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start(binary, database, port, deadline):
    proc = subprocess.Popen([str(binary), "serve", str(database), str(port)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    base = f"http://127.0.0.1:{port}"
    try:
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError("service exited during startup")
            try:
                require(base, "/health")
                return proc, base
            except (OSError, urllib.error.URLError):
                time.sleep(0.01)
        raise TimeoutError("service startup exceeded scenario deadline")
    except BaseException:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3)
        raise


def run(args):
    started = time.monotonic()
    deadline = started + args.timeout
    proc = None
    stop = threading.Event()
    ledger_lock = threading.Lock()
    accepted = {}
    counters = {"stale_rejections": 0, "duplicate_ack_rejections": 0}
    workers = None
    with tempfile.TemporaryDirectory(prefix="knight-fault-") as directory:
        database = pathlib.Path(directory) / "queue.sqlite"
        port = available_port()
        try:
            proc, base = start(args.binary, database, port, deadline)
            for i in range(args.tasks):
                if time.monotonic() >= deadline:
                    raise TimeoutError("submission exceeded scenario deadline")
                require(base, "/tasks", {"id": f"task-{i:06}", "queue": "fault-test",
                    "payload": {"sequence": i}, "max_attempts": 3, "retry_delay_ms": 0})
            abandoned = {}
            for i in range(min(args.workers, args.tasks)):
                task = require(base, "/claims", {"queue": "fault-test",
                    "worker": f"paused-{i}", "lease_ms": args.lease_ms})
                if task["request"]["id"] in abandoned:
                    raise RuntimeError("fixture lease expired while preparing paused workers; increase --lease-ms")
                abandoned[task["request"]["id"]] = task["lease"]
            # These workers survive conceptually but stop renewing. Their lease
            # ownership must not survive reclamation, even with the same daemon DB.
            proc.kill()
            proc.wait(timeout=2)
            proc, base = start(args.binary, database, port, deadline)
            until = max(lease["expires_at_ms"] for lease in abandoned.values()) / 1000
            while time.time() <= until:
                if time.monotonic() >= deadline:
                    raise TimeoutError("lease expiry exceeded scenario deadline")
                time.sleep(0.005)

            def complete(path, body, barrier=None):
                if barrier is not None:
                    barrier.wait(timeout=3)
                return request(base, path, body)

            def worker(index):
                name = f"worker-{index}"
                while not stop.is_set() and time.monotonic() < deadline:
                    with ledger_lock:
                        if len(accepted) == args.tasks:
                            return
                    task = require(base, "/claims", {"queue": "fault-test", "worker": name, "lease_ms": 5000})
                    if task is None:
                        time.sleep(0.005)
                        continue
                    task_id = task["request"]["id"]
                    generation = task["lease"]["generation"]
                    result = {"sequence": task["request"]["payload"]["sequence"], "generation": generation}
                    path = "/tasks/" + task_id + "/complete"
                    ack = {"worker": name, "generation": generation, "result": result}
                    if task_id in abandoned:
                        old = abandoned[task_id]
                        stale = {"worker": old["worker"], "generation": old["generation"], "result": "STALE"}
                        barrier = threading.Barrier(2)
                        # Race both requests; rejection cannot depend on arrival order.
                        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as race:
                            old_future = race.submit(complete, path, stale, barrier)
                            status, _ = complete(path, ack, barrier)
                            old_status, old_body = old_future.result(timeout=3)
                        if old_status != 409:
                            raise AssertionError(("stale acknowledgement accepted", old_status, old_body))
                        with ledger_lock:
                            counters["stale_rejections"] += 1
                    else:
                        status, _ = complete(path, ack)
                    if status != 200:
                        raise AssertionError(("current acknowledgement failed", task_id, status))
                    # Deliberately discard the success body and retry as if it was
                    # lost. GET must recover the original durable result.
                    if result["sequence"] % 5 == 0:
                        duplicate_status, _ = complete(path, ack)
                        if duplicate_status != 409:
                            raise AssertionError(("duplicate completion accepted", duplicate_status))
                        persisted = require(base, "/tasks/" + task_id)
                        if persisted["status"] != "completed" or persisted["result"] != result:
                            raise AssertionError("lost acknowledgement reconciliation changed result")
                        with ledger_lock:
                            counters["duplicate_ack_rejections"] += 1
                    with ledger_lock:
                        if task_id in accepted:
                            raise AssertionError("multiple accepted results for " + task_id)
                        accepted[task_id] = result
                raise TimeoutError("workers exceeded scenario deadline")

            workers = concurrent.futures.ThreadPoolExecutor(max_workers=args.workers)
            futures = [workers.submit(worker, i) for i in range(args.workers)]
            for future in concurrent.futures.as_completed(futures, timeout=max(0.01, deadline-time.monotonic())):
                future.result()
            if len(accepted) != args.tasks or counters["stale_rejections"] != len(abandoned):
                raise AssertionError((len(accepted), counters))
            # Crash once more after acknowledgement and verify durable terminal results.
            proc.kill()
            proc.wait(timeout=2)
            proc, base = start(args.binary, database, port, deadline)
            for task_id, result in accepted.items():
                if time.monotonic() >= deadline:
                    raise TimeoutError("verification exceeded scenario deadline")
                task = require(base, "/tasks/" + task_id)
                expected_generation = 2 if task_id in abandoned else 1
                if task["status"] != "completed" or task["result"] != result or task["attempts"] != expected_generation:
                    raise AssertionError(("unexpected persisted task", task))
            report = {"schema": 1, "scenario": "crash-lease-takeover-ack-race",
                "tasks": args.tasks, "workers": args.workers, "lease_ms": args.lease_ms,
                "daemon_crashes": 2, "accepted_results": len(accepted), **counters,
                "elapsed_seconds": round(time.monotonic()-started, 3),
                "invariants": "passed", "external_execution_tested": False}
            return report
        finally:
            stop.set()
            if workers is not None:
                workers.shutdown(wait=True, cancel_futures=True)
            if proc is not None and proc.poll() is None:
                proc.kill()
                proc.wait(timeout=3)


def integer_between(low, high):
    def parse(value):
        number = int(value)
        if not low <= number <= high:
            raise argparse.ArgumentTypeError(f"must be {low}..{high}")
        return number
    return parse


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=pathlib.Path, default=pathlib.Path(__file__).resolve().parents[1]/"target/debug/knight-queue")
    parser.add_argument("--tasks", type=integer_between(1, 10000), default=64)
    parser.add_argument("--workers", type=integer_between(1, 64), default=8)
    parser.add_argument("--lease-ms", type=integer_between(50, 5000), default=500)
    parser.add_argument("--timeout", type=integer_between(5, 300), default=30)
    parser.add_argument("--report", type=pathlib.Path)
    args = parser.parse_args()
    report = run(args)
    encoded = json.dumps(report, indent=2) + "\n"
    print(encoded, end="")
    if args.report:
        args.report.write_text(encoded)
