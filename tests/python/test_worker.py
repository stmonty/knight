"""Fault responses at the worker/API boundary; no Docker dependency."""
import importlib.util
import pathlib
import unittest
from unittest.mock import patch

path = pathlib.Path(__file__).resolve().parents[2] / "examples/saint_worker.py"
spec = importlib.util.spec_from_file_location("worker", path)
worker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(worker)


class WorkerFaults(unittest.TestCase):
    def test_lost_completion_response_uses_durable_result(self):
        result = {"artifact": "result.json"}
        with patch.object(worker, "api", side_effect=[ConnectionResetError(), {"status": "completed", "result": result}]) as api:
            task = worker.complete_with_reconciliation("knight", "/tasks/one", {"worker": "w", "generation": 1}, result)
        self.assertEqual(task["result"], result)
        self.assertEqual([call.args[1] for call in api.call_args_list], ["/tasks/one/complete", "/tasks/one"])

    def test_unknown_completion_does_not_reexecute(self):
        with patch.object(worker, "api", side_effect=[ConnectionResetError(), ConnectionResetError()]) as api:
            with self.assertRaises(worker.CompletionUncertain):
                worker.complete_with_reconciliation("knight", "/tasks/one", {"worker": "w", "generation": 1}, {})
        self.assertEqual(api.call_count, 2)

    def test_new_owner_cannot_be_overwritten(self):
        current = {"status": "running", "lease": {"worker": "new", "generation": 2}}
        with patch.object(worker, "api", side_effect=[ConnectionResetError(), current]) as api:
            with self.assertRaises(worker.LeaseLost):
                worker.complete_with_reconciliation("knight", "/tasks/one", {"worker": "old", "generation": 1}, {})
        self.assertEqual(api.call_count, 2)

    def test_revoked_lease_stops_before_downstream_mutation(self):
        task = {"request": {"id": "one", "payload": {"image": "ubuntu:24.04", "command": ["echo", "hello"]}}, "lease": {"generation": 1}}
        with patch.object(worker, "api", side_effect=[task, ConnectionResetError()]) as api:
            with self.assertRaises(worker.LeaseLost):
                worker.work("knight", "saint", "rollouts", "worker")
        self.assertEqual([call.args[0] for call in api.call_args_list], ["knight", "knight"])
        self.assertEqual(api.call_args_list[-1].args[1], "/tasks/one/renew")


if __name__ == "__main__":
    unittest.main()
