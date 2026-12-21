import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from runpod_experiments.workflow import run_owned_workload, reconcile_cleanup
from runpod_experiments.attempts import AttemptLedger
from runpod_experiments.runpod import ProviderError


class WorkflowTests(unittest.TestCase):
    def test_accepts_small_future_supervisor_heartbeat_skew_during_workload(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "supervisor.json").write_text(
                json.dumps({"heartbeat_epoch": 1001, "stopping": False}),
                encoding="utf-8",
            )

            class FinishedProcess:
                returncode = 0

                def __init__(self):
                    self.codes = iter((None, 0, 0))

                def poll(self):
                    return next(self.codes)

            class Collector:
                def poll(self):
                    return None

                def wait(self, timeout=None):
                    return None

            store = SimpleNamespace(directory=root)
            ledger = SimpleNamespace(path=root / "execution.sqlite3")
            supervisor = SimpleNamespace(poll=lambda: None)
            with patch("runpod_experiments.workflow.upload_bundle"), \
                    patch("runpod_experiments.workflow.launch_collector",
                          return_value=Collector()), \
                    patch("runpod_experiments.workflow.start_python",
                          return_value=FinishedProcess()):
                result = run_owned_workload(
                    None, ledger, "attempt", "project", store,
                    source_root=root, manifest={"run.py": "sha256"},
                    key_file=root / "key", known_hosts=root / "known_hosts",
                    remote_root="/work", script="run.py", arguments=(),
                    timeout_seconds=5, result_names=(), control_directory=root,
                    supervisor=supervisor, clock=lambda: 1000, sleep=lambda _delay: None,
                )

            self.assertEqual(result["exit_code"], 0)

    def test_failed_upload_still_requests_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch("runpod_experiments.workflow.upload_bundle", side_effect=RuntimeError("failure")):
                with self.assertRaises(RuntimeError):
                    run_owned_workload(None, None, "attempt", "project", None, source_root=directory,
                        manifest={"run.py": "hash"}, key_file="key", known_hosts="hosts", remote_root="/work",
                        script="run.py", arguments=[], timeout_seconds=10, result_names=[],
                        control_directory=directory, supervisor=None)
            self.assertTrue((Path(directory) / "stop.request").exists())

    def test_cleanup_retries_and_confirms_provider_absence(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = AttemptLedger(Path(directory) / "runs.sqlite")
            ledger.reserve("a", "hybrid-inference", "hybrid-test", "hybrid-")
            ledger.claim_create("a")
            ledger.bind("a", "pod-1")
            class Client:
                fails = 1
                def pods(self):
                    if self.fails:
                        self.fails -= 1
                        raise ProviderError("temporary")
                    return []
                def pod(self, pod_id): raise ProviderError("not found", 404)
            now = [0]
            result = reconcile_cleanup(Client(), ledger, "a", "hybrid-inference", directory,
                max_seconds=10, interval=1, clock=lambda: now[0], sleep=lambda n: now.__setitem__(0, now[0] + n))
            self.assertTrue(result["terminated"])
            self.assertEqual(result["last_error_type"], "ProviderError")


if __name__ == "__main__":
    unittest.main()
