import asyncio
from pathlib import Path
import sys
import unittest
from unittest.mock import AsyncMock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "python"))
from knight import APIError, CapacityTimeout, Client


class AdmissionTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_during_capacity_read_releases_gate_without_submitting_again(self):
        client = Client()
        reading = asyncio.Event()

        async def wait_for_release(**kwargs):
            reading.set()
            await asyncio.Future()

        client.capacity = wait_for_release
        client._request = AsyncMock(side_effect=APIError(429, "full"))
        waiting = asyncio.create_task(client.create("template", "cancelled", capacity_timeout=5))
        await asyncio.wait_for(reading.wait(), 1)

        # Another caller can time out waiting for this client's gate.
        with self.assertRaises(CapacityTimeout):
            await client.create("template", "short", capacity_timeout=0.03)
        waiting.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiting
        self.assertEqual(client._request.await_count, 2)

        client.capacity = AsyncMock(return_value={"available": 1})
        client._request.side_effect = [APIError(429, "full"), {"state": "ready", "id": "accepted"}]
        box = await client.create("template", "next", capacity_timeout=1)
        self.assertEqual(box.id, "accepted")
        first, retry = client._request.await_args_list[-2:]
        self.assertEqual(first, retry)

    async def test_conflicting_request_is_terminal_even_with_a_wait_budget(self):
        client = Client()
        client._request = AsyncMock(side_effect=APIError(409, "different specification"))
        client.capacity = AsyncMock()
        with self.assertRaises(APIError) as caught:
            await client.create("template", "duplicate", capacity_timeout=1)
        self.assertEqual(caught.exception.status, 409)
        client.capacity.assert_not_awaited()

    async def test_cancel_in_flight_create_retires_exact_spec(self):
        client = Client()
        sent = asyncio.Event()
        closed = []

        async def request(method, path, body=None):
            if path == "/sandboxes":
                sent.set()
                await asyncio.Future()
            self.assertEqual((method, path), ("POST", "/attempts/close"))
            closed.append(body)
            return None

        client._request = request
        task = asyncio.create_task(client.create("image", "key", 60))
        await sent.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(closed, [{"template": "image", "attempt_id": "key", "ttl": 60}])
