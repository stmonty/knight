"""Async trainer client for the Knight sandbox service (Python 3.10+)."""
import asyncio
import http.client
import json
import math
import urllib.error
import urllib.request
from contextlib import asynccontextmanager
from dataclasses import dataclass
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


@dataclass(frozen=True)
class Result:
    exit_code: int
    stdout: str
    stderr: str
    stdout_truncated: bool
    stderr_truncated: bool


class Client:
    def __init__(self, url="http://127.0.0.1:7448", *, poll_interval=0.1, wait_timeout=60):
        self.url = url.rstrip("/")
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
                    current = await self._request("GET", path + "?wait_ms=1000")
                    # Older daemons return immediately. Pace their transient replies.
                    if current["state"] in transient:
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
        try:
            return await self._request("POST", "/sandboxes", spec)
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
                    return await self._request("POST", "/sandboxes", spec)
                finally:
                    self._capacity_gate.release()
            except asyncio.TimeoutError as exc:
                raise CapacityTimeout(f"capacity wait expired for {spec['attempt_id']}") from exc
            except APIError as exc:
                if exc.status != 429:
                    raise

    async def create(self, template, attempt_id, ttl=300, *, capacity_timeout=0):
        record = await self._admit({"template": template, "attempt_id": attempt_id, "ttl": ttl},
                                   capacity_timeout)
        sandbox = Sandbox(self, record["id"])
        await self._wait(sandbox.path, record, {"pending"}, "ready", min(ttl, self.wait_timeout), long_poll=True)
        return sandbox

    @asynccontextmanager
    async def attempt(self, template, attempt_id, ttl=300, *, capacity_timeout=0):
        sandbox = await self.create(template, attempt_id, ttl, capacity_timeout=capacity_timeout)
        try:
            yield sandbox
        finally:
            await sandbox.close()


class Sandbox:
    def __init__(self, client, sandbox_id):
        self.client = client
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

    async def result(self):
        """Wait for the recorded outcome. Cancelling this wait leaves the step running."""
        record = self._submitted or await self.inspect()
        op = await self.client._wait(self.path, record, {"pending", "running"}, "exited",
                                     record["spec"]["timeout"] + self.client.wait_timeout, long_poll=True)
        return Result(**{key: op[key] for key in Result.__dataclass_fields__})
