"""End-to-end runtime checks. Use --config and --template for a configured microVM."""
import argparse
import asyncio
import json
import os
import sqlite3
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "python"))
from knight import APIError, CapacityTimeout, Client, InfrastructureError, KnightError, Sandbox


async def exercise(args, directory):
    if args.config:
        config, template = Path(args.config).resolve(), args.template
    else:
        image = subprocess.check_output(
            ["docker", "image", "inspect", "--format", "{{.Id}}", args.image], text=True).strip()
        template = "smoke-v1"
        config = directory / "templates.json"
        config.write_text(json.dumps({"templates": {
            template: {"backend": "docker", "image": image},
            "missing-image": {"backend": "docker", "image": "sha256:" + "0" * 64},
        }}))
    command = [args.binary, "serve", str(directory / "test.sqlite"), "0", str(config)]
    env = {**os.environ, "KNIGHT_CAPACITY": "2"}
    proc = None
    boxes = []
    client = None

    async def start():
        nonlocal proc, client
        proc = await asyncio.create_subprocess_exec(*command, env=env, stderr=asyncio.subprocess.PIPE)
        line = (await asyncio.wait_for(proc.stderr.readline(), 10)).decode()
        assert "Knight listening on " in line, line
        client = Client(line.split()[-1], poll_interval=0.05, transport=args.transport)

    async def create(key, ttl=180):
        # Record the handle as soon as intent is durable, including failed starts.
        record = await client._request("POST", "/sandboxes", {"attempt_id": key, "template": template, "ttl": ttl})
        box = Sandbox(client, record["id"])
        boxes.append(box.id)
        return await client.create(template, key, ttl)

    async def conflict(call, code):
        try:
            await call
        except APIError as exc:
            assert exc.status == code, exc
        else:
            raise AssertionError(f"expected HTTP {code}")

    async def running(box, key):
        op = await client._request("POST", box.path + "/exec",
                                   {"step_id": key, "argv": ["sleep", "60"], "timeout": 70})
        await client._wait("/operations/" + op["id"], op, {"pending"}, "running", 5)
        return op

    try:
        await start()
        if not args.config:
            # A missing local image fails before the trainer can submit any step.
            try:
                await client.create("missing-image", "boot-failure")
            except InfrastructureError as exc:
                assert exc.verdict == {"outcome": "infrastructure_failure",
                                       "source": "runtime", "reason": "boot_failed"}, exc.record
                await client.close_attempt("boot-failure")
            else:
                raise AssertionError("missing image unexpectedly started")
        # Race a cancellation against boot, while the other slot stays occupied.
        held = await create("held")
        key = "cancel/while booting"
        async def boot():
            async with client.attempt(template, key, ttl=60):
                await asyncio.Future()

        task = asyncio.create_task(boot())
        async def wait_for_admission():
            while True:
                try:
                    return await client.inspect_attempt(key)
                except APIError as exc:
                    if exc.status != 404:
                        raise
                    await asyncio.sleep(0.01)
        accepted = await asyncio.wait_for(wait_for_admission(), 5)
        boxes.append(accepted["id"])
        task.cancel()
        try:
            await asyncio.wait_for(task, 30)
        except asyncio.CancelledError:
            pass
        assert (await client.inspect_attempt(key))["state"] == "closed"
        assert (await client.capacity())["available"] == 1
        await held.close()
        a, b = await asyncio.gather(create("attempt-a"), create("attempt-b"))
        assert [s async for s in a.history()] == []
        status = await client.capacity()
        assert status == {"limit": 2, "pending": 0, "ready": 2, "closing": 0, "available": 0}, status
        try:
            await client.create(template, "no-slot", capacity_timeout=0.1)
        except CapacityTimeout:
            pass
        else:
            raise AssertionError("capacity wait should have expired")
        await conflict(client.create(template, "too-many"), 429)
        await conflict(client.create(template, "attempt-a", 90), 409)
        write = ["sh", "-c", "echo turn >> file; echo bad >&2; exit 1"]
        edit = await a.submit("edit", write)
        result = await Client(client.url, transport=args.transport).operation(edit.id).result()
        assert result.reason_code == "nonzero_exit"
        assert result.submitted_at_ms <= result.started_at_ms <= result.finished_at_ms
        assert result.exit_code == 1 and result.stderr == "bad\n"
        assert result.operation_id == edit.id and await edit.verdict() is None
        grade = await edit.record_verdict("student_failure", reason="answer differs from expected")
        assert grade["source"] == "trainer" and grade["outcome"] == "student_failure"
        await conflict(edit.record_verdict("passed"), 409)
        broken = await b.submit("broken-grader", ["sh", "-c", """echo '{"outcome":"student_failure"}'; exit 1"""])
        assert (await broken.result()).exit_code == result.exit_code
        assert await broken.verdict() is None
        await conflict(client._request("POST", broken.path + "/verdict",
                                       {"outcome": "student_failure", "source": "runtime"}), 422)
        assert (await broken.record_verdict("infrastructure_failure", reason="grader fixture missing"))["source"] == "trainer"
        assert await a.exec("edit", write) == result
        await conflict(a.exec("edit", ["true"]), 409)
        assert (await a.exec("read", ["cat", "file"])).stdout == "turn\n"
        assert (await b.exec("private", ["test", "!", "-e", "file"])).exit_code == 0
        data = bytes(range(256)) * 192
        await b.write_file("upload", "sample.bin", data)
        assert await b.read_file("download", "sample.bin") == data
        await b.exec("change", ["sh", "-c", "echo changed > sample.bin"])
        await b.write_file("upload", "sample.bin", data)
        assert await b.read_file("fresh", "sample.bin") == b"changed\n"
        assert await b.read_file("download", "sample.bin") == data
        await conflict(b.write_file("upload", "sample.bin", b"other"), 409)
        await conflict(b.read_file("bad-path", "../sample.bin"), 400)
        await b.exec("symlink", ["ln", "-s", "/etc", "outside"])
        try:
            await b.read_file("linked", "outside/passwd")
        except KnightError:
            pass
        else:
            raise AssertionError("followed symlink outside workspace")
        if args.seed:
            assert (await b.exec("seed", ["cat", args.seed])).exit_code == 0
        clipped = await b.exec("bounded", ["python3", "-c", "print('x'*100000)"])
        assert len(clipped.stdout) == 65536 and clipped.stdout_truncated and not clipped.stderr_truncated
        # One sandbox stays busy while another finishes a step; teardown has its own slot.
        op = await running(a, "slow")
        slow = client.operation(op["id"])
        await conflict(slow.record_verdict("student_failure"), 409)
        waiter = asyncio.create_task(slow.result())
        await asyncio.sleep(0.05)
        waiter.cancel()
        try:
            await waiter
        except asyncio.CancelledError:
            pass
        assert (await slow.inspect())["state"] == "running"
        await conflict(a.exec("overlap", ["true"]), 409)
        assert (await b.exec("parallel", ["echo", "ok"])).stdout == "ok\n"
        assert (await client._request("GET", "/operations/" + op["id"]))["state"] == "running"
        op_path = "/operations/" + op["id"]
        await conflict(client._request("GET", op_path + "?wait_ms=3001"), 400)
        # A bounded read can return the running state. Closing wakes all readers.
        loop = asyncio.get_running_loop()
        start_wait = loop.time()
        assert (await client._request("GET", op_path + "?wait_ms=100"))["state"] == "running"
        assert loop.time() - start_wait >= 0.09
        readers = [asyncio.create_task(client._request("GET", op_path + "?wait_ms=3000"))
                   for _ in range(3)]
        await asyncio.sleep(0.1)
        assert not any(reader.done() for reader in readers)
        close_task = asyncio.create_task(a.close())
        try:
            records = await asyncio.wait_for(asyncio.gather(*readers), 2)
            assert all(r["state"] == "unknown" for r in records)
        finally:
            await asyncio.wait_for(close_task, 15)
        assert (await client._request("GET", "/operations/" + op["id"]))["state"] == "unknown"

        # Preserve an idle, stateful attempt through a daemon restart.
        idle = await create("idle")
        assert (await idle.exec("write", ["sh", "-c", "echo kept > state"])).exit_code == 0
        op = await running(b, "interrupted")
        proc.kill()
        await proc.wait()
        await start()
        assert (await client._request("GET", "/operations/" + op["id"]))["state"] == "unknown"
        assert (await client.operation(op["id"]).inspect())["reason_code"] == "daemon_restarted"
        recovered = client.operation(op["id"])
        assert await recovered.verdict() == {"source": "runtime", "outcome": "infrastructure_failure",
                                             "reason": "daemon_restarted"}
        await conflict(recovered.record_verdict("student_failure"), 409)
        archived = Sandbox(client, a.id)
        history = [s async for s in archived.history(page_size=1)]
        assert [(s["step_id"], s["state"]) for s in history] == [
            ("edit", "exited"), ("read", "exited"), ("slow", "unknown")], history
        assert history[0]["id"] == edit.id
        assert history[0]["verdict"] == grade and history[-1]["verdict"] is None
        assert await client.operation(edit.id).record_verdict("student_failure", reason=grade["reason"]) == grade
        assert [s async for s in archived.history(after=edit.id)] == history[1:]
        assert await client.operation(edit.id).result() == result
        await conflict(client._request("GET", archived.path + "/steps?after=" + op["id"]), 400)
        await conflict(client._request("GET", archived.path + "/steps?limit=101"), 400)
        await conflict(client._request("GET", "/sandboxes/missing/steps"), 404)
        await Sandbox(client, b.id).close()
        await conflict(Sandbox(client, b.id).exec("after-loss", ["true"]), 409)
        assert await Sandbox(client, a.id).exec("edit", write) == result

        restored = await client.create(template, "idle", 180)
        assert restored.id == idle.id
        assert (await restored.exec("recover", ["cat", "state"])).stdout == "kept\n"
        if not args.config:
            # A restarted container has lost its tmpfs even if its name and ID match.
            subprocess.run(["docker", "restart", "knight-" + idle.id], check=True, stdout=subprocess.DEVNULL)
            try:
                await restored.exec("after-reset", ["true"])
            except InfrastructureError as exc:
                assert exc.record["state"] == "unknown"
            else:
                raise AssertionError("accepted a replacement workspace")
        await restored.close()

        c = await create("timeout")
        try:
            await c.exec("deadline", ["sleep", "60"], timeout=1)
        except InfrastructureError as exc:
            assert exc.record["reason_code"] == "deadline_exceeded", exc.record
            assert exc.record["deadline_origin"] in ("host", "guest"), exc.record
            assert exc.verdict is None
            assert exc.record["state"] == "unknown"
        else:
            raise AssertionError("expected timeout retirement")
        await c.close()
        # TTL also applies during provisioning and to clients that never return.
        spec = {"template": template, "attempt_id": "abandoned", "ttl": 1}
        abandoned = await client._request("POST", "/sandboxes", spec)
        boxes.append(abandoned["id"])
        path = "/sandboxes/" + abandoned["id"]
        closed = await client._wait(path, abandoned, {"pending", "ready", "closing"}, "closed", 60)
        assert closed["error"] == "sandbox TTL expired", closed
        assert (await client._request("POST", "/sandboxes", spec))["state"] == "closed"
        # Two independent trainers contend for the same two slots.
        peer = Client(client.url, transport=args.transport)
        async def sample(trainer, i):
            async with trainer.attempt(template, f"burst-{i}", ttl=120, capacity_timeout=60) as box:
                boxes.append(box.id)
                status = await trainer.capacity()
                assert status["pending"] + status["ready"] + status["closing"] <= 2, status
                assert (await box.exec("step", ["echo", str(i)])).stdout == f"{i}\n"
                return box.id

        results = await asyncio.gather(*(sample(peer if i % 2 else client, i) for i in range(6)),
                                       return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result
        assert len(set(results)) == 6
        assert (await client.capacity())["available"] == 2
        with sqlite3.connect(directory / "test.sqlite") as db:
            assert db.execute("SELECT count(*) FROM rollout_boxes WHERE attempt='no-slot'").fetchone() == (0,)
        print("Passed rollout isolation, concurrency, retries, crash recovery, timeouts, expiry, capacity contention and cleanup.")
    finally:
        try:
            if proc is not None and proc.returncode is None and client is not None:
                await asyncio.gather(*(Sandbox(client, box).close() for box in boxes))
        finally:
            if proc is not None and proc.returncode is None:
                proc.terminate()
                await proc.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--transport", choices=("stdlib", "native"), default="stdlib")
    parser.add_argument("--binary", default=str(ROOT / "target/debug/knight"))
    parser.add_argument("--image", default="python:3.12-slim")
    parser.add_argument("--config", help="use this configured backend, including a KVM host")
    parser.add_argument("--template", help="template name in --config")
    parser.add_argument("--seed", help="also check this file exists in the template workspace")
    args = parser.parse_args()
    if bool(args.config) != bool(args.template):
        parser.error("--config and --template must be used together")
    with tempfile.TemporaryDirectory() as temp:
        asyncio.run(exercise(args, Path(temp)))
