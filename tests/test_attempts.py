import json
import os
import sqlite3
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from runpod_experiments.attempts import AttemptError, AttemptLedger, reconcile_candidate
from runpod_experiments.contracts import FailureCategory
from runpod_experiments.errors import ExecutionError
from runpod_experiments.ownership import delete_attempt
from runpod_experiments.supervision import CleanupMonitor, run_supervisor
from runpod_experiments.runpod import ProviderError
from runpod_experiments.resource_policy import ResourcePolicy


class AttemptTests(unittest.TestCase):
    def test_ambiguous_create_is_not_retried_and_candidate_requires_unique_name(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            ledger.reserve("attempt-1", "hybrid-inference", "hybrid-example-123", "hybrid-")
            ledger.claim_create("attempt-1")
            with self.assertRaises(AttemptError):
                ledger.claim_create("attempt-1")
            self.assertIsNone(reconcile_candidate(ledger, "attempt-1", []))
            candidate = {"name": "hybrid-example-123", "id": "pod-1", "status": "RUNNING"}
            with self.assertRaises(AttemptError):
                reconcile_candidate(ledger, "attempt-1", [candidate, candidate])
            self.assertEqual(reconcile_candidate(ledger, "attempt-1", [candidate]), "pod-1")
            ledger.bind("attempt-1", "pod-1")
            with self.assertRaises(AttemptError):
                ledger.bind("attempt-1", "pod-2")
            self.assertEqual(AttemptLedger(ledger.path).get("attempt-1")["pod_id"], "pod-1")
            ledger.terminated("attempt-1", "pod-1")
            self.assertEqual(ledger.get("attempt-1")["state"], "terminated")
            with closing(sqlite3.connect(ledger.path)) as db:
                self.assertEqual([r[0] for r in db.execute("SELECT event FROM events ORDER BY sequence")],
                                 ["reserved", "create_claimed", "bound", "terminated"])

    def test_concurrent_create_claim_has_one_winner(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            ledger.reserve("attempt-1", "hybrid-inference", "hybrid-example-123", "hybrid-")
            results = []
            def claim():
                try:
                    ledger.claim_create("attempt-1")
                    results.append("claimed")
                except AttemptError:
                    results.append("refused")
            threads = [threading.Thread(target=claim) for _ in range(2)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertCountEqual(results, ["claimed", "refused"])

    def test_delete_requires_live_exact_identity_and_project(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            ledger.reserve("attempt-1", "hybrid-inference", "hybrid-example-123", "hybrid-")
            ledger.claim_create("attempt-1")
            ledger.bind("attempt-1", "pod-1")
            class FakeClient:
                name = "foreign-pod"
                deleted = []
                def pod(self, pod_id):
                    return {"id": pod_id, "name": self.name}
                def _delete_pod(self, pod_id):
                    self.deleted.append(pod_id)
            client = FakeClient()
            with self.assertRaises(AttemptError):
                delete_attempt(client, ledger, "attempt-1", "hybrid-inference")
            client.name = "hybrid-example-123"
            with self.assertRaises(AttemptError):
                delete_attempt(client, ledger, "attempt-1", "miap-protocol")
            self.assertEqual(client.deleted, [])
            delete_attempt(client, ledger, "attempt-1", "hybrid-inference")
            self.assertEqual(client.deleted, ["pod-1"])
            self.assertEqual(ledger.get("attempt-1")["state"], "active")

    def test_cleanup_requires_three_confirmed_absences_and_retries_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            ledger.reserve("attempt-1", "hybrid-inference", "hybrid-example-123", "hybrid-")
            ledger.claim_create("attempt-1")
            ledger.bind("attempt-1", "pod-1")
            class FakeClient:
                exists = True
                broken = False
                def pods(self):
                    if self.broken:
                        raise ProviderError("timeout")
                    return [{"id": "pod-1", "name": "hybrid-example-123", "status": "RUNNING"}] if self.exists else []
                def pod(self, pod_id):
                    if not self.exists:
                        raise ProviderError("not found", 404)
                    return {"id": pod_id, "name": "hybrid-example-123"}
                def _delete_pod(self, pod_id):
                    self.exists = False
            client = FakeClient()
            monitor = CleanupMonitor(client, ledger, "attempt-1", "hybrid-inference")
            self.assertEqual(monitor.observe(stop=True), "delete_requested")
            self.assertEqual(monitor.observe(), "confirming_absence")
            client.broken = True
            with self.assertRaises(ProviderError):
                monitor.observe()
            client.broken = False
            self.assertEqual(monitor.observe(), "confirming_absence")
            self.assertEqual(monitor.observe(), "confirming_absence")
            self.assertEqual(monitor.observe(), "terminated")
            self.assertEqual(ledger.get("attempt-1")["state"], "terminated")

    def test_supervisor_latches_deadline_and_persists_heartbeat(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self):
                    return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id = "attempt-1"
                project_id = "project-one"
                policy = None
                stopping = False
                calls = []
                def observe(self, stop=False):
                    self.calls.append(stop)
                    return "terminated" if len(self.calls) == 2 else "active"
            monitor = FakeMonitor()
            ticks = iter([100, 100, 100, 110, 110])
            state = run_supervisor(monitor, directory, 105, interval=1,
                clock=lambda: next(ticks), sleep=lambda _: None, max_polls=2)
            self.assertEqual(monitor.calls, [False, True])
            self.assertTrue(state["terminated"])
            self.assertTrue((Path(directory) / "stop.request").exists())
            self.assertTrue((Path(directory) / "supervisor.json").exists())

    def test_supervisor_persists_stop_file_reason(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "hybrid-inference", None, False
                def observe(self, stop=False):
                    return "terminated" if stop else "active"

            (Path(directory) / "stop.request").touch()
            state = run_supervisor(
                FakeMonitor(), directory, 200, interval=1, clock=lambda: 100,
                sleep=lambda _: None, max_polls=1)
            self.assertTrue(state["stopping"])
            self.assertEqual(state["stop_reason"], "stop_file_requested")

    def test_supervisor_persists_error_limit_reason(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): raise RuntimeError("synthetic provider read failure")
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "hybrid-inference", None, False
                def observe(self, stop=False): raise AssertionError("observe must not run")

            state = run_supervisor(
                FakeMonitor(), directory, 200, interval=1, error_limit=1,
                clock=lambda: 100, sleep=lambda _: None, max_polls=1)
            self.assertTrue(state["stopping"])
            self.assertEqual(state["stop_reason"], "supervisor_error_limit")
            self.assertEqual(state["last_error_type"], "RuntimeError")

    def test_supervisor_persists_only_a_sanitized_execution_error_code(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "synthetic", None, False
                def observe(self, stop=False):
                    raise ExecutionError(
                        FailureCategory.TRANSIENT_READ, "pod_detail_timeout")

            state = run_supervisor(
                FakeMonitor(), directory, 200, interval=1, error_limit=1,
                clock=lambda: 100, sleep=lambda _: None, max_polls=1)
            persisted = json.loads(
                (Path(directory) / "supervisor.json").read_bytes())
            self.assertEqual(state["last_error_type"], "ExecutionError")
            self.assertEqual(state["last_error_code"], "pod_detail_timeout")
            self.assertEqual(persisted["last_error_code"], "pod_detail_timeout")
            self.assertNotIn("last_error_message", state)
            self.assertNotIn("error message", json.dumps(persisted))

    def test_supervisor_preserves_first_stop_reason_through_cleanup_polls(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []

            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "synthetic", None, False

                def __init__(self):
                    self.calls = 0
                    self.stop_reason = None

                def observe(self, stop=False):
                    self.calls += 1
                    if self.calls == 1:
                        raise ExecutionError(
                            FailureCategory.TRANSIENT_READ, "pod_detail_timeout")
                    self.stop_reason = "stop_file_requested"
                    self.stopping = True
                    return "terminated"

            state = run_supervisor(
                FakeMonitor(), directory, 200, interval=1, error_limit=1,
                clock=lambda: 100, sleep=lambda _: None, max_polls=2)
            persisted = json.loads(
                (Path(directory) / "supervisor.json").read_bytes())
            self.assertTrue(state["terminated"])
            self.assertEqual(state["stop_reason"], "supervisor_error_limit")
            self.assertEqual(persisted["stop_reason"], "supervisor_error_limit")
            self.assertEqual(state["last_error_code"], "pod_detail_timeout")
            self.assertEqual(persisted["last_error_code"], "pod_detail_timeout")

    def test_supervisor_drops_malformed_error_codes(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "synthetic", None, False
                def observe(self, stop=False):
                    error = ExecutionError(
                        FailureCategory.TRANSIENT_READ, "pod_detail_timeout")
                    error.code = "private value with spaces"
                    raise error

            state = run_supervisor(
                FakeMonitor(), directory, 200, interval=1, error_limit=1,
                clock=lambda: 100, sleep=lambda _: None, max_polls=1)
            persisted = json.loads(
                (Path(directory) / "supervisor.json").read_bytes())
            self.assertNotIn("last_error_code", state)
            self.assertNotIn("last_error_code", persisted)
            self.assertNotIn("private value", json.dumps(persisted))

    def test_supervisor_recovers_from_a_transient_windows_heartbeat_replace_error(self):
        self._check_supervisor_replace_errors(1, None)

    def test_supervisor_recovers_from_a_delayed_windows_heartbeat_replace_error(self):
        self._check_supervisor_replace_errors(4, None)

    def test_supervisor_recovers_after_extended_windows_replace_contention(self):
        self._check_supervisor_replace_errors(8, None)

    def test_supervisor_requests_cleanup_after_windows_replace_retries_exhaust(self):
        self._check_supervisor_replace_errors(11, "supervisor_state_write_failed")

    def test_supervisor_does_not_retry_unclassified_permission_errors(self):
        self._check_supervisor_replace_errors(
            1, "supervisor_state_write_failed", winerror=None)

    def _check_supervisor_replace_errors(self, failures, expected_reason, *, winerror=5):
        class FakeClient:
            def pods(self): return []

        class FakeMonitor:
            client = FakeClient()
            attempt_id, project_id, policy, stopping = "a", "synthetic", None, False

            def __init__(self): self.calls = []

            def observe(self, stop=False):
                self.calls.append(stop)
                return "delete_requested" if stop else "active"

        real_replace = os.replace
        replace_calls = 0

        def replace_with_contention(source, destination):
            nonlocal replace_calls
            replace_calls += 1
            if replace_calls <= failures:
                error = PermissionError("synthetic Windows lock")
                if winerror is not None:
                    error.winerror = winerror
                raise error
            real_replace(source, destination)

        with tempfile.TemporaryDirectory() as directory:
            monitor = FakeMonitor()
            sleeps = []
            with patch("runpod_experiments.supervision.os.replace", replace_with_contention):
                state = run_supervisor(monitor, directory, 200, interval=1,
                    clock=lambda: 100, monotonic=lambda: 100, sleep=sleeps.append, max_polls=2)
            stopped = expected_reason is not None
            self.assertEqual(monitor.calls, [False, stopped])
            self.assertEqual(replace_calls, failures + (1 if stopped else 2))
            retry_delays = [0.025, 0.050, 0.100, 0.200, 0.400, 0.800, 1.600, 2.0, 2.0, 2.0]
            if not stopped:
                self.assertEqual(sleeps, retry_delays[:failures] + [1])
            elif winerror is None:
                self.assertEqual(sleeps, [1])
            else:
                self.assertEqual(sleeps, retry_delays + [1])
            self.assertEqual(state.get("stop_reason"), expected_reason)
            self.assertEqual((Path(directory) / "stop.request").exists(), stopped)
            persisted = json.loads((Path(directory) / "supervisor.json").read_bytes())
            self.assertEqual(persisted, state)
            failure = state.get("state_write_failure")
            if stopped:
                self.assertEqual(failure["stage"], "atomic_replace")
                self.assertEqual(failure["error_type"], "PermissionError")
                self.assertEqual(failure.get("winerror"), winerror)
                self.assertEqual(failure["replacement_attempts"], failures if winerror else 1)
            else:
                self.assertIsNone(failure)

    def test_supervisor_deadline_survives_wall_clock_moving_back(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "hybrid-inference", None, False
                calls = []
                def observe(self, stop=False):
                    self.calls.append(stop)
                    return "terminated" if stop else "active"
            ticks = iter([0, 0, 6])
            monitor = FakeMonitor()
            state = run_supervisor(monitor, directory, 105, interval=1, clock=lambda: 100,
                monotonic=lambda: next(ticks), sleep=lambda _: None, max_polls=2)
            self.assertTrue(state["terminated"])
            self.assertEqual(monitor.calls, [False, True])

    def test_supervisor_restart_reuses_persisted_monotonic_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "hybrid-inference", None, False
                def __init__(self): self.calls = []
                def observe(self, stop=False):
                    self.calls.append(stop)
                    return "terminated" if stop else "active"

            boot = {"kind": "linux_boot_uuid", "value": "01234567-89ab-cdef-0123-456789abcdef"}
            first = FakeMonitor()
            state = run_supervisor(
                first, directory, 110, interval=1, clock=lambda: 100,
                monotonic=lambda: 1000, sleep=lambda _: None, max_polls=1,
                boot_identity_provider=lambda: boot)
            self.assertEqual(first.calls, [False])
            self.assertEqual(state["monotonic_deadline"], 1010)

            restarted = FakeMonitor()
            state = run_supervisor(
                restarted, directory, 110, interval=1, clock=lambda: 101,
                monotonic=lambda: 1011, sleep=lambda _: None, max_polls=1,
                boot_identity_provider=lambda: boot)
            self.assertEqual(restarted.calls, [True])
            self.assertEqual(state["stop_reason"], "supervisor_deadline")

    def test_supervisor_restart_after_boot_change_latches_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "hybrid-inference", None, False
                def __init__(self): self.calls = []
                def observe(self, stop=False):
                    self.calls.append(stop)
                    return "terminated" if stop else "active"

            first_boot = {"kind": "linux_boot_uuid", "value": "01234567-89ab-cdef-0123-456789abcdef"}
            second_boot = {"kind": "linux_boot_uuid", "value": "fedcba98-7654-3210-fedc-ba9876543210"}
            run_supervisor(
                FakeMonitor(), directory, 200, interval=1, clock=lambda: 100,
                monotonic=lambda: 10, sleep=lambda _: None, max_polls=1,
                boot_identity_provider=lambda: first_boot)

            restarted = FakeMonitor()
            state = run_supervisor(
                restarted, directory, 200, interval=1, clock=lambda: 101,
                monotonic=lambda: 11, sleep=lambda _: None, max_polls=1,
                boot_identity_provider=lambda: second_boot)
            self.assertEqual(restarted.calls, [True])
            self.assertEqual(state["stop_reason"], "host_boot_identity_changed")

    def test_supervisor_latches_wall_clock_rollback(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "hybrid-inference", None, False
                def __init__(self): self.calls = []
                def observe(self, stop=False):
                    self.calls.append(stop)
                    return "terminated" if stop else "active"

            wall = iter([100, 100, 100, 90, 90])
            ticks = iter([0, 0, 1])
            monitor = FakeMonitor()
            state = run_supervisor(
                monitor, directory, 200, interval=1, clock=lambda: next(wall),
                monotonic=lambda: next(ticks), sleep=lambda _: None, max_polls=2,
                boot_identity_provider=lambda: {
                    "kind": "linux_boot_uuid", "value": "01234567-89ab-cdef-0123-456789abcdef"})
            self.assertEqual(monitor.calls, [False, True])
            self.assertEqual(state["stop_reason"], "wall_clock_moved_backwards")

    def test_supervisor_fails_closed_without_boot_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            class FakeClient:
                def pods(self): return []
            class FakeMonitor:
                client = FakeClient()
                attempt_id, project_id, policy, stopping = "a", "hybrid-inference", None, False
                calls = []
                def observe(self, stop=False): self.calls.append(stop)

            monitor = FakeMonitor()
            with self.assertRaisesRegex(RuntimeError, "host_boot_identity_unavailable"):
                run_supervisor(
                    monitor, directory, 200, max_polls=1,
                    boot_identity_provider=lambda: None)
            self.assertEqual(monitor.calls, [])

    def test_supervisor_reconciles_claimed_unique_create_after_controller_loss(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            name = "hybrid-test-" + "a" * 32
            ledger.reserve("attempt-1", "hybrid-inference", name, "hybrid-")
            ledger.claim_reconcilable_create("attempt-1", [])
            class FakeClient:
                def pods(self):
                    return [{"id": "pod-1", "name": name, "status": "RUNNING"}]
                def pod(self, pod_id):
                    return {"id": pod_id, "name": name, "status": "RUNNING"}
                def _delete_pod(self, pod_id):
                    self.deleted = pod_id
            client = FakeClient()
            monitor = CleanupMonitor(client, ledger, "attempt-1", "hybrid-inference")
            self.assertEqual(monitor.observe(stop=True), "delete_requested")
            self.assertEqual(ledger.get("attempt-1")["pod_id"], "pod-1")
            self.assertEqual(client.deleted, "pod-1")

    def test_instance_limit_counts_unresolved_creates_in_ledger(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            ledger.reserve("a", "hybrid-inference", "hybrid-test-" + "a" * 32, "hybrid-")
            ledger.reserve("b", "hybrid-inference", "hybrid-test-" + "b" * 32, "hybrid-")
            ledger.claim_reconcilable_create("a", [])
            with self.assertRaises(AttemptError):
                ledger.claim_reconcilable_create("b", [])

    def test_cancel_before_create_prevents_late_claim(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            ledger.reserve("a", "hybrid-inference", "hybrid-test-" + "a" * 32, "hybrid-")
            ledger.cancel_uncreated("a")
            with self.assertRaises(AttemptError):
                ledger.claim_reconcilable_create("a", [])
            self.assertEqual(CleanupMonitor(None, ledger, "a", "hybrid-inference").observe(stop=True), "not_created")

    def test_price_or_shape_violation_triggers_exact_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            ledger.reserve("a", "hybrid-inference", "hybrid-test-one", "hybrid-")
            ledger.claim_create("a")
            ledger.bind("a", "pod-1")
            class Client:
                deleted = False
                def pods(self): return [{"id": "pod-1", "name": "hybrid-test-one", "status": "RUNNING"}]
                def pod(self, pod_id): return {"id": pod_id, "name": "hybrid-test-one", "status": "RUNNING", "cost": 3, "cloud": "SECURE"}
                def _delete_pod(self, pod_id): self.deleted = True
            client = Client()
            policy = ResourcePolicy({"max_hourly_usd": 1, "expected_shape": {"cloud": "SECURE"}, "request_sha256": "0" * 64}, "hash")
            self.assertIsNone(policy.violation({"status": "PROVISIONING", "cost": 0.5, "cloud": None}))
            self.assertIsNotNone(policy.violation({"status": "EXITED", "cost": 0.5, "cloud": "SECURE"}))
            self.assertEqual(CleanupMonitor(client, ledger, "a", "hybrid-inference", policy).observe(), "delete_requested")
            self.assertTrue(client.deleted)


if __name__ == "__main__":
    unittest.main()
