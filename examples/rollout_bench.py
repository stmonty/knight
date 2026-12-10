"""Measure trainer-visible latency on a temporary single-host Knight daemon."""
import argparse
import asyncio
import json
import math
import sqlite3
from pathlib import Path
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "python"))
from knight import Client, Sandbox


def summarize(values):
    ordered = sorted(values)
    return {key: round(1000 * ordered[math.ceil(len(values) * p) - 1], 1)
            for key, p in (("p50_ms", 0.50), ("p95_ms", 0.95))}


async def benchmark(args, directory):
    image = subprocess.check_output(
        ["docker", "image", "inspect", "--format", "{{.Id}}", args.image], text=True).strip()
    daemon = await asyncio.create_subprocess_exec(
        args.binary, "serve", str(directory / "bench.sqlite"), "0", stderr=asyncio.subprocess.PIPE)
    client = None
    times = {"create": [], "exec": [], "close": []}

    async def timed(name, call):
        start = time.perf_counter()
        value = await call
        times[name].append(time.perf_counter() - start)
        return value

    async def attempt(index):
        box = await timed("create", client.create(image, f"sample-{index}", capacity_timeout=args.capacity_timeout))
        try:
            for key, ms in (("admission", box.admission_ms), ("boot", box.boot_ms)):
                if ms is not None:
                    times.setdefault(key, []).append(ms / 1000)
            for step in range(args.steps):
                result = await timed("exec", box.exec(str(step), ["true"]))
                for name, ms in (result.docker_timing or {}).items():
                    times.setdefault(name.removesuffix("_ms"), []).append(ms / 1000)
                if result.guest_elapsed_ms is not None:
                    times.setdefault("guest_process", []).append(result.guest_elapsed_ms / 1000)
                if result.exit_code:
                    raise RuntimeError(result)
        finally:
            await timed("close", box.close())

    try:
        line = (await asyncio.wait_for(daemon.stderr.readline(), 10)).decode().strip()
        if not line.startswith("Knight listening on "):
            raise RuntimeError(line)
        client = Client(line.split()[-1], transport=args.transport)
        capacity = (await client._request("GET", "/capabilities"))["capacity"]
        if min(args.concurrency, args.attempts) > capacity and args.capacity_timeout == 0:
            raise ValueError(f"host has {capacity} slots; set --capacity-timeout to benchmark admission waits")
        start = time.perf_counter()
        for first in range(0, args.attempts, args.concurrency):
            # Finish cleanup in every sibling even if another attempt fails.
            results = await asyncio.gather(
                *(attempt(i) for i in range(first, min(first + args.concurrency, args.attempts))),
                return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException):
                    raise result
        elapsed = time.perf_counter() - start
        return {"transport": args.transport, "image_id": image, "attempts": args.attempts, "steps_per_attempt": args.steps,
                "concurrency": args.concurrency, "capacity": capacity, "capacity_timeout": args.capacity_timeout,
                "elapsed_s": round(elapsed, 3),
                "steps_per_s_including_lifecycle": round(len(times["exec"]) / elapsed, 2),
                **{name: summarize(values) for name, values in times.items()}}
    finally:
        try:
            # A create can be accepted even if the client's wait timed out.
            # Only inspect the disposable database owned by this benchmark.
            if client is not None and daemon.returncode is None:
                db = sqlite3.connect(directory / "bench.sqlite")
                try:
                    live = db.execute("SELECT id FROM rollout_boxes WHERE state != 'closed'").fetchall()
                finally:
                    db.close()
                await asyncio.gather(*(Sandbox(client, sandbox_id).close() for sandbox_id, in live))
        finally:
            if daemon.returncode is None:
                daemon.terminate()
            await daemon.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/knight")
    parser.add_argument("--transport", choices=("stdlib", "native"), default="stdlib")
    parser.add_argument("--image", default="python:3.12-slim")
    parser.add_argument("--attempts", type=int, default=16)
    parser.add_argument("--steps", type=int, default=5)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--capacity-timeout", type=float, default=0,
                        help="seconds to wait for admission after the host reports it is full")
    args = parser.parse_args()
    if not math.isfinite(args.capacity_timeout) or args.capacity_timeout < 0:
        parser.error("capacity-timeout must be finite and nonnegative")
    if min(args.attempts, args.steps, args.concurrency) < 1:
        parser.error("attempts, steps and concurrency must be positive")
    with tempfile.TemporaryDirectory() as tmp:
        print(json.dumps(asyncio.run(benchmark(args, Path(tmp))), indent=2))
