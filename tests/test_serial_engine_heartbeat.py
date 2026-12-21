import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from runpod_experiments.contracts import (
    SUPERVISOR_HEARTBEAT_FUTURE_SKEW_SECONDS,
    SUPERVISOR_HEARTBEAT_MAX_AGE_SECONDS,
)
from runpod_experiments.errors import ExecutionError
from runpod_experiments.serial_engine import SerialExecutionEngine


class SerialEngineSupervisorHeartbeatTests(unittest.TestCase):
    def setUp(self):
        self.now = 1_000.0
        self.engine = SerialExecutionEngine.__new__(SerialExecutionEngine)
        self.engine.store = SimpleNamespace(project_id="heartbeat-test-project")
        self.engine.clock = lambda: self.now
        self.process = SimpleNamespace(pid=1234, poll=lambda: None)
        self.attempt = {
            "attempt_id": "attempt-1",
            "attempt_sha256": "a" * 64,
            "deadline_epoch": 2_000.0,
        }
        self.policy_sha256 = "b" * 64

    def _write_state(self, directory, **overrides):
        state = {
            "ready": True,
            "pid": self.process.pid,
            "attempt_id": self.attempt["attempt_id"],
            "project_id": self.engine.store.project_id,
            "attempt_sha256": self.attempt["attempt_sha256"],
            "deadline_epoch": self.attempt["deadline_epoch"],
            "policy_sha256": self.policy_sha256,
            "heartbeat_epoch": self.now - SUPERVISOR_HEARTBEAT_MAX_AGE_SECONDS,
            "stopping": False,
            "terminated": False,
        }
        state.update(overrides)
        (Path(directory) / "supervisor.json").write_text(json.dumps(state), encoding="utf-8")

    def _check(self, directory):
        self.engine._check_supervisor(
            self.process, Path(directory), self.attempt, self.policy_sha256)

    def test_accepts_heartbeat_at_the_bounded_maximum_age(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(directory)
            self._check(directory)

    def test_accepts_heartbeat_with_small_future_clock_skew(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(
                directory,
                heartbeat_epoch=self.now + SUPERVISOR_HEARTBEAT_FUTURE_SKEW_SECONDS,
            )
            self._check(directory)

    def test_rejects_heartbeat_beyond_future_clock_skew_allowance(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(
                directory,
                heartbeat_epoch=self.now + SUPERVISOR_HEARTBEAT_FUTURE_SKEW_SECONDS + 0.001,
            )
            with self.assertRaises(ExecutionError) as caught:
                self._check(directory)
            self.assertEqual(caught.exception.code, "supervisor_heartbeat_from_future")

    def test_accepts_heartbeat_during_bounded_provider_poll(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(directory, heartbeat_epoch=self.now - 40)
            self._check(directory)

    def test_rejects_heartbeat_older_than_the_bounded_maximum_age(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(
                directory,
                heartbeat_epoch=self.now - SUPERVISOR_HEARTBEAT_MAX_AGE_SECONDS - 1,
            )
            with self.assertRaises(ExecutionError) as caught:
                self._check(directory)
            self.assertEqual(caught.exception.code, "supervisor_heartbeat_stale")

    def test_reports_stopping_predicate_separately_from_heartbeat_staleness(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(directory, stopping=True)
            with self.assertRaises(ExecutionError) as caught:
                self._check(directory)
            self.assertEqual(caught.exception.code, "supervisor_stopping")

    def test_reports_identity_mismatch_separately_from_heartbeat_staleness(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(directory, policy_sha256="c" * 64)
            with self.assertRaises(ExecutionError) as caught:
                self._check(directory)
            self.assertEqual(caught.exception.code, "supervisor_identity_mismatch")

    def test_retries_a_transient_supervisor_state_read_error(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(directory)
            state_path = Path(directory) / "supervisor.json"
            original_read_bytes = Path.read_bytes
            failed_once = False

            def transient_read(path):
                nonlocal failed_once
                if path == state_path and not failed_once:
                    failed_once = True
                    raise PermissionError("synthetic transient sharing violation")
                return original_read_bytes(path)

            with patch.object(Path, "read_bytes", transient_read):
                self.engine._read_state(state_path, sleep=lambda _delay: None)
                self._check(directory)
            self.assertTrue(failed_once)

    def test_retries_a_transient_incomplete_atomic_state_observation(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(directory)
            state_path = Path(directory) / "supervisor.json"
            original_read_bytes = Path.read_bytes
            failed_once = False

            def transient_read(path):
                nonlocal failed_once
                if path == state_path and not failed_once:
                    failed_once = True
                    return b'{"ready":'
                return original_read_bytes(path)

            with patch.object(Path, "read_bytes", transient_read):
                self.engine._read_state(state_path, sleep=lambda _delay: None)
            self.assertTrue(failed_once)

    def test_persistent_supervisor_state_read_error_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            self._write_state(directory)
            state_path = Path(directory) / "supervisor.json"
            with patch.object(Path, "read_bytes", side_effect=PermissionError):
                with self.assertRaises(ExecutionError) as caught:
                    self.engine._read_state(state_path, sleep=lambda _delay: None)
            self.assertEqual(caught.exception.code, "supervisor_state_unavailable")


if __name__ == "__main__":
    unittest.main()
