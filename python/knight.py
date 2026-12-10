"""Async trainer client for the Knight sandbox service (Python 3.10+)."""
import asyncio
import base64
import http.client
import json
import math
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Literal
from urllib.parse import quote, urlencode


class KnightError(RuntimeError):
    """A request failed or a sandbox could not be made ready."""


class APIError(KnightError):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status


class CapacityTimeout(KnightError):
    """The trainer's deadline for retrying a capacity rejection elapsed."""


class InfrastructureError(KnightError):
    def __init__(self, record):
        super().__init__(record.get("error") or f"unexpected state {record['state']}")
        self.record = record
        self.verdict = record.get("verdict")


@dataclass(frozen=True)
class Result:
    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool
    reason_code: str | None = None
    submitted_at_ms: int | None = None
    started_at_ms: int | None = None
    finished_at_ms: int | None = None
    guest_elapsed_ms: int | None = None
    docker_timing: dict | None = None
    operation_id: str | None = None


class Client:
    def __init__(self, url="http://127.0.0.1:7448", *, poll_interval=0.1, wait_timeout=60, transport="stdlib"):
        self.url = url.rstrip("/")
        self._native = None
        if transport == "native":
            try:
                from knight_native import HttpTransport
            except ModuleNotFoundError as exc:
                raise ImportError("Install the knight-native extension to use the native transport") from exc
            self._native = HttpTransport()
        elif transport != "stdlib":
            raise ValueError("transport must be stdlib or native")
        self._cleanup_tasks = set()
        self.interval = poll_interval
        self.wait_timeout = wait_timeout
        # A saturated trainer needs only one outstanding slot read. Keep the
        # executor available to the steps and closes that will free those slots.
        self._capacity_gate = asyncio.Lock()

    def operation(self, operation_id):
        """Reconnect to a submitted step using its durable ID."""
        return Operation(self, operation_id)

    async def _request(self, method, path, body=None):
        def send():
            if self._native is not None:
                status, data = self._native.request(method, self.url + path, None if body is None else json.dumps(body))
                if not 200 <= status < 300:
                    raise APIError(status, data)
                return json.loads(data)
            request = urllib.request.Request(
                self.url + path, method=method, headers={"Content-Type": "application/json"},
                data=None if body is None else json.dumps(body).encode())
            try:
                with urllib.request.urlopen(request, timeout=5) as res:
                    return json.load(res)
            except urllib.error.HTTPError as exc:
                with exc:
                    message = exc.read().decode(errors="replace")
                raise APIError(exc.code, message) from exc

        for attempt in range(3):
            try:
                return await asyncio.to_thread(send)
            except (OSError, http.client.HTTPException) as exc:
                if attempt == 2:
                    raise KnightError(f"{method} {path}: {exc}") from exc
                await asyncio.sleep(0.1 * (2 ** attempt))

    async def _wait(self, path, record, transient, expected, timeout, *, long_poll=False):
        async def poll():
            current = record
            loop = asyncio.get_running_loop()
            while current["state"] in transient:
                if long_poll:
                    start = loop.time()
                    previous_state = current["state"]
                    current = await self._request("GET", path + "?wait_ms=1000")
                    # Older daemons return immediately. Pace their transient replies.
                    if current["state"] == previous_state:
                        await asyncio.sleep(max(0, self.interval - (loop.time() - start)))
                else:
                    await asyncio.sleep(self.interval)
                    current = await self._request("GET", path)
            if current["state"] != expected:
                raise InfrastructureError(current)
            return current

        return await asyncio.wait_for(poll(), timeout)

    async def capacity(self, *, wait_ms=0):
        """Read host slot counts. A positive wait holds the read while full."""
        if not isinstance(wait_ms, int) or not 0 <= wait_ms <= 3000:
            raise ValueError("wait_ms must be an integer in 0..3000")
        return await self._request("GET", f"/capacity?wait_ms={int(wait_ms)}")

    async def _admit(self, spec, capacity_timeout):
        if not math.isfinite(capacity_timeout) or capacity_timeout < 0:
            raise ValueError("capacity_timeout must be finite and nonnegative")

        async def post_create():
            try:
                return await self._request("POST", "/sandboxes", spec)
            except asyncio.CancelledError as cancelled:
                # A cancelled socket read can race the committing create on the daemon.
                try:
                    await self._cleanup(self.close_attempt(spec["attempt_id"], template=spec["template"], ttl=spec["ttl"]))
                except Exception as error:
                    raise cancelled from error
                raise

        try:
            return await post_create()
        except APIError as exc:
            if exc.status != 429 or capacity_timeout == 0:
                raise

        loop = asyncio.get_running_loop()
        deadline = loop.time() + capacity_timeout

        def remaining():
            seconds = deadline - loop.time()
            if seconds <= 0:
                raise CapacityTimeout(f"capacity wait expired for {spec['attempt_id']}")
            return seconds

        while True:
            try:
                seconds = remaining()
                await asyncio.wait_for(self._capacity_gate.acquire(), seconds)
                try:
                    seconds = remaining()
                    wait_ms = math.ceil(min(seconds, 1) * 1000)
                    await asyncio.wait_for(self.capacity(wait_ms=wait_ms), seconds)
                    remaining()
                    # Only this POST consumes capacity. Retry the original key even
                    # on a full snapshot: another caller may have admitted it.
                    return await post_create()
                finally:
                    self._capacity_gate.release()
            except asyncio.TimeoutError as exc:
                raise CapacityTimeout(f"capacity wait expired for {spec['attempt_id']}") from exc
            except APIError as exc:
                if exc.status != 429:
                    raise

    async def create(self, template, attempt_id, ttl=300, *, capacity_timeout=0):
        start = asyncio.get_running_loop().time()
        record = await self._admit({"template": template, "attempt_id": attempt_id, "ttl": ttl},
                                   capacity_timeout)
        sandbox = Sandbox(self, record["id"])
        sandbox.admission_ms = round(1000 * (asyncio.get_running_loop().time() - start))
        try:
            ready = await self._wait(sandbox.path, record, {"pending"}, "ready", min(ttl, self.wait_timeout), long_poll=True)
        except asyncio.CancelledError as cancelled:
            try:
                await self._cleanup(sandbox.close())
            except Exception as error:
                raise cancelled from error
            raise
        if ready.get("ready_at_ms") is not None and ready.get("admitted_at_ms") is not None:
            sandbox.boot_ms = max(0, ready["ready_at_ms"] - ready["admitted_at_ms"])
        return sandbox

    async def inspect_attempt(self, attempt_id):
        return await self._request("GET", "/attempts?" + urlencode({"attempt_id": attempt_id}))

    async def close_attempt(self, attempt_id, *, template=None, ttl=300):
        """Close by attempt ID. Supply the original spec to also fence an in-flight create."""
        if template is None:
            record = await self.inspect_attempt(attempt_id)
            await Sandbox(self, record["id"]).close()
            return
        record = await self._request("POST", "/attempts/close", {
            "template": template, "attempt_id": attempt_id, "ttl": ttl})
        if record is not None:
            sandbox = Sandbox(self, record["id"])
            await self._wait(sandbox.path, record, {"closing"}, "closed", self.wait_timeout, long_poll=True)

    async def _cleanup(self, coro):
        task = asyncio.create_task(coro)
        self._cleanup_tasks.add(task)
        task.add_done_callback(self._cleanup_tasks.discard)
        await asyncio.shield(task)

    @asynccontextmanager
    async def attempt(self, template, attempt_id, ttl=300, *, capacity_timeout=0):
        try:
            sandbox = await self.create(template, attempt_id, ttl, capacity_timeout=capacity_timeout)
        except (APIError, CapacityTimeout, InfrastructureError):
            raise
        except (asyncio.TimeoutError, KnightError):
            await self._cleanup(self.close_attempt(attempt_id, template=template, ttl=ttl))
            raise
        try:
            yield sandbox
        finally:
            await self._cleanup(sandbox.close())


class Sandbox:
    def __init__(self, client, sandbox_id):
        self.client = client
        self.admission_ms = None
        self.boot_ms = None
        self.id = sandbox_id
        self.path = "/sandboxes/" + quote(sandbox_id, safe="")

    async def submit(self, step_id, argv, timeout=30):
        """Return a handle as soon as the daemon has recorded the step."""
        record = await self.client._request("POST", self.path + "/exec", {
            "step_id": step_id, "argv": argv, "timeout": timeout})
        return Operation(self.client, record["id"], record)

    async def exec(self, step_id, argv, timeout=30):
        operation = await self.submit(step_id, argv, timeout)
        return await operation.result()

    async def _file(self, step_id, action, timeout):
        record = await self.client._request("POST", self.path + "/exec", {
            "step_id": step_id, "file": action, "timeout": timeout})
        result = await Operation(self.client, record["id"], record).result()
        if result.exit_code or result.stdout_truncated:
            raise KnightError(result.stderr or "workspace file transfer failed")
        return result

    async def write_file(self, step_id, path, data, *, timeout=30):
        """Atomically replace a workspace file with up to 48 KiB of bytes."""
        if not isinstance(data, bytes) or len(data) > 48 * 1024:
            raise ValueError("data must be bytes of at most 48 KiB")
        await self._file(step_id, {"op": "write", "path": path,
                                  "data": base64.b64encode(data).decode("ascii")}, timeout)

    async def read_file(self, step_id, path, *, timeout=30):
        """Return up to 48 KiB from one regular workspace file."""
        result = await self._file(step_id, {"op": "read", "path": path}, timeout)
        return base64.b64decode(result.stdout, validate=True)

    async def history(self, *, after=None, page_size=32):
        """Yield step IDs, operation IDs and states in submission order."""
        if type(page_size) is not int or not 1 <= page_size <= 100:
            raise ValueError("page_size must be an integer in 1..100")
        while True:
            query = {"limit": page_size}
            if after is not None:
                query["after"] = after
            page = await self.client._request("GET", self.path + "/steps?" + urlencode(query))
            for step in page["steps"]:
                yield step
            after = page["next_after"]
            if after is None:
                return

    async def close(self):
        record = await self.client._request("DELETE", self.path)
        await self.client._wait(self.path, record, {"closing"}, "closed", self.client.wait_timeout, long_poll=True)


class Operation:
    def __init__(self, client, operation_id, submitted=None):
        self.client = client
        self.id = operation_id
        self.path = "/operations/" + quote(operation_id, safe="")
        self._submitted = submitted

    async def inspect(self):
        """Read the latest durable operation record."""
        return await self.client._request("GET", self.path)

    async def verdict(self):
        """Read the durable grade or None, including after output retention expires."""
        return await self.client._request("GET", self.path + "/verdict")

    async def record_verdict(self, outcome: Literal["passed", "student_failure", "infrastructure_failure"],
                             *, reason: str | None = None):
        """Record the trainer's assessment of a completed command. Identical retries are safe."""
        return await self.client._request("POST", self.path + "/verdict",
                                          {"outcome": outcome, "reason": reason})

    async def result(self):
        """Wait for the recorded outcome. Cancelling this wait leaves the step running."""
        record = self._submitted or await self.inspect()
        op = await self.client._wait(self.path, record, {"pending", "running"}, "exited",
                                     record["spec"]["timeout"] + self.client.wait_timeout, long_poll=True)
        fields = {key: op[key] for key in Result.__dataclass_fields__ if key in op}
        fields["operation_id"] = self.id
        return Result(**fields)
