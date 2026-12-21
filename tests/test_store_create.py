import base64
import io
import json
import re
import os
from pathlib import Path
import subprocess
import struct
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from dataclasses import replace

from runpod_experiments.contracts import (
    AdmissionGroupScope, ApprovalScope, AttemptPlan, BillingStatus, CleanupStatus, ExecutionOutcome,
    ExecutionPlan, FailureCategory, OperationalStatus, PodProvisioningSpec,
    ManifestFile, ProjectPolicy, QuoteObservation, ResourceKind, ResourceProfile,
    RetryPolicy, ScientificVerdict, TransferDirection, TransferManifest,
    StageStatus, encode_document, sha256_bytes,
)
from runpod_experiments.artifacts import ArtifactStore
from runpod_experiments.collection_process import launch_execution_store
from runpod_experiments.create_spec import pod_create_request_sha256
from runpod_experiments.errors import ExecutionError
from runpod_experiments.execution_store import ExecutionStore
from runpod_experiments.interactive_ssh import SSHInteractiveProcess
from runpod_experiments.interactive_workload import InteractiveDriver
from runpod_experiments.remote_process import start_python
from runpod_experiments.run_collection import collect_owned_once
from runpod_experiments.serial_engine import (
    AttemptWorkload, SerialAttemptResult, SerialExecutionEngine,
)
from runpod_experiments.parallel_engine import ParallelExecutionEngine, ParallelJob
from runpod_experiments.ssh import ssh_public_key_fingerprint
from runpod_experiments.state_config import StateStoreConfig
from runpod_experiments.store_create import StoreCreateController
from runpod_experiments.supervision import StoreCleanupMonitor
from runpod_experiments.upload import upload_bundle
from upload_test_support import direct_upload_runner


ZERO = "0" * 64
ONE = "1" * 64
NOW = 1_900_000_000
REGION = "EU-TEST-1"


class FakeCreateClient:
    def __init__(self, kind, key_fingerprint):
        self.kind = kind
        self.keys = {key_fingerprint}
        self.inventory = []
        self.create_calls = []
        self.create_error = None
        self.response = None
        self.gpu_queries = []
        self.detail = None

    def pods(self):
        return [dict(item) for item in self.inventory]

    def ssh_key_fingerprints(self):
        return frozenset(self.keys)

    def pod(self, pod_id):
        if not isinstance(self.detail, dict) or self.detail.get("id") != pod_id:
            raise AssertionError("unexpected fake Pod detail request")
        return dict(self.detail)

    def cpu_offer(self, resource_id, vcpu_count):
        self.assertions = (resource_id, vcpu_count)
        return {"id": resource_id, "price": {"securePerVcpu": 0.075},
                "ramGbPerVcpu": 2, "vcpu": {"min": 4, "max": 4},
                "availability": "HIGH",
                "dataCenters": [{"id": REGION, "availability": "HIGH"}]}

    def gpu_offer(self, resource_id, gpu_count=1, *, min_cuda_version=None):
        self.gpu_queries.append((resource_id, gpu_count, min_cuda_version))
        return {"id": resource_id, "memory": 48, "secure": True,
                "price": {"secure": 0.59}, "maxCount": {"secure": 4},
                "dataCenters": [{"id": REGION, "availability": "HIGH"}]}

    def _create_pod(self, request):
        self.create_calls.append(dict(request))
        if self.create_error is not None:
            raise self.create_error
        return self.response or {"id": "pod-created-001", "name": request["name"]}


class StoreCreateControllerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="store-create-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.now = NOW
        self.kind = ResourceKind.CPU
        self.key_blob = struct.pack(">I", len(b"ssh-ed25519")) + b"ssh-ed25519" + bytes(range(32))
        self.public_key = "ssh-ed25519 " + base64.b64encode(self.key_blob).decode("ascii") + " fixture"
        self.key_fingerprint = ssh_public_key_fingerprint(self.public_key)
        self.key_path = self.root / "controller.pub"
        self.key_path.write_text(self.public_key + "\n", encoding="utf-8")
        self._open_attempt(ResourceKind.CPU)

    def _open_attempt(self, kind, *, retry=None, attempt_id=None,
                      job_id="job-create", pod_name="nebula-run-001"):
        self.kind = kind
        self.state_config = StateStoreConfig(self.root / "state", "TEST-HOST")
        self.project = ProjectPolicy(
            "synthetic-nebula", ("nebula-",), ZERO, ("TEST-HOST",), 1)
        self.scope = ApprovalScope(
            "approval-create", self.project.project_id, "TEST-HOST", ZERO,
            sha256_bytes(encode_document("project_policy", self.project)), ONE, "2" * 64,
            5_000_000, 1_000_000, 600, 1, self.now + 3600, 1)
        if kind is ResourceKind.CPU:
            profile = ResourceProfile(
                kind, "cpu-small", 300_000, (REGION,), "sha256:" + ZERO,
                20, 4, 8)
            quote = QuoteObservation(
                kind, profile.resource_id, 4, 4, 300_000, 0, True,
                (REGION,), self.now - 1, ONE, 8)
            attempt_id = attempt_id or "attempt-cpu"
        else:
            profile = ResourceProfile(
                kind, "NVIDIA A40", 590_000, (REGION,), "sha256:" + ZERO,
                30, 8, 32, 1, 48, "12.4")
            quote = QuoteObservation(
                kind, profile.resource_id, 1, 4, 590_000, 0, True,
                (REGION,), self.now - 1, ONE, 48, "12.4")
            attempt_id = attempt_id or "attempt-gpu"
        self.plan = ExecutionPlan(
            job_id, self.project, self.scope, "a" * 40, "3" * 64,
            "4" * 64, "5" * 64, (profile,),
            PodProvisioningSpec("runpod/base@sha256:" + ZERO, ("22/tcp",)),
            TransferManifest((), 4096, 4096),
            retry or RetryPolicy(1, 600, (FailureCategory.TRANSIENT_READ,)))
        attempt = AttemptPlan(
            attempt_id, self.plan.job_id, self.scope.approval_id, 1,
            pod_create_request_sha256(self.plan.provisioning, profile, REGION,
                                      pod_name),
            sha256_bytes(encode_document("quote_observation", quote)), quote,
            sha256_bytes(encode_document("project_policy", self.project)),
            self.plan.source_sha256, self.plan.config_sha256, self.plan.package_sha256,
            profile, REGION, 300, 60, self.now, self.now + 360)
        self.attempt_plan = attempt
        self.store = self.state_config.open_execution_store(
            self.project.project_id, clock=lambda: self.now)
        self.store.reserve_attempt(self.plan, attempt, pod_name)
        self.attempt = self.store.get_attempt(attempt_id)
        self.client = FakeCreateClient(kind, self.key_fingerprint)
        self.supervisor_directory = (
            self.state_config.state_root / self.project.project_id / attempt_id / "supervisor")
        self.supervisor_directory.mkdir(parents=True)
        self.process = SimpleNamespace(pid=4242, poll=lambda: None)
        policy_sha256 = sha256_bytes(encode_document("project_policy", self.project))
        (self.supervisor_directory / "supervisor.json").write_text(json.dumps({
            "ready": True, "stopping": False, "terminated": False, "pid": self.process.pid,
            "attempt_id": attempt_id, "project_id": self.project.project_id,
            "deadline_epoch": self.attempt["deadline_epoch"],
            "attempt_sha256": self.attempt["attempt_sha256"],
            "policy_sha256": policy_sha256, "heartbeat_epoch": self.now,
        }), encoding="utf-8")
        self.controller = StoreCreateController(
            self.client, self.store, self.state_config, clock=lambda: self.now,
            sleep=lambda _duration: None)

    def create(self):
        return self.controller.create(
            self.attempt["attempt_id"], self.process, self.supervisor_directory,
            self.key_path)

    def set_live_cpu_detail(self, receipt):
        self.client.detail = {
            "id": receipt.pod_id, "name": receipt.pod_name, "status": "RUNNING",
            "cost": 0.3, "cloud": "SECURE", "disk": 20, "dataCenterId": REGION,
            "image": "runpod/base@sha256:" + ZERO, "mounts": {},
            "cpu": {"id": "cpu-small", "vcpuCount": 4, "memory": 8},
            "ports": ["22/tcp"],
            "ssh": {"direct": {"host": "127.0.0.1", "port": 2222, "username": "root"}},
        }

    def test_cpu_create_binds_verified_preflight_and_returns_safe_receipt(self):
        receipt = self.create()
        self.assertEqual(receipt.pod_id, "pod-created-001")
        self.assertEqual(receipt.pod_name, "nebula-run-001")
        self.assertEqual(receipt.request_sha256, pod_create_request_sha256(
            self.plan.provisioning, self.plan.resource_options[0], REGION, "nebula-run-001"))
        self.assertEqual(self.client.create_calls[0]["cpu"], {
            "id": "cpu-small", "vcpuCount": 4})
        self.assertEqual(self.store.get_attempt(self.attempt["attempt_id"])["state"], "active")
        self.assertEqual([event["event_type"] for event in self.store.events()][-2:],
                         ["create_claimed", "pod_bound"])
        preflight = next(event["payload"] for event in self.store.events()
                         if event["event_type"] == "create_preflight_checked")
        self.assertNotIn(self.public_key, json.dumps(preflight))
        self.assertEqual(preflight["ssh_key_fingerprint"], self.key_fingerprint)

    def test_accepts_small_future_supervisor_heartbeat_skew_before_create(self):
        path = self.supervisor_directory / "supervisor.json"
        state = json.loads(path.read_text(encoding="utf-8"))
        state["heartbeat_epoch"] = self.now + 2
        path.write_text(json.dumps(state), encoding="utf-8")

        receipt = self.create()

        self.assertEqual(receipt.pod_id, "pod-created-001")

    def test_rejects_supervisor_heartbeat_beyond_future_skew_before_create(self):
        path = self.supervisor_directory / "supervisor.json"
        state = json.loads(path.read_text(encoding="utf-8"))
        state["heartbeat_epoch"] = self.now + 2.001
        path.write_text(json.dumps(state), encoding="utf-8")

        with self.assertRaises(ExecutionError) as caught:
            self.create()

        self.assertEqual(caught.exception.code, "supervisor_heartbeat_stale")
        self.assertEqual(self.client.create_calls, [])

    def test_missing_registered_key_cancels_before_provider_create(self):
        self.client.keys.clear()
        with self.assertRaises(ExecutionError) as caught:
            self.create()
        self.assertEqual(caught.exception.code, "ssh_public_key_not_registered")
        self.assertEqual(self.client.create_calls, [])
        self.assertEqual(self.store.get_attempt(self.attempt["attempt_id"])["state"], "cancelled")

    def test_allowlisted_quote_region_failure_is_recorded_before_safe_cancel(self):
        code = "selected_region_not_available"
        self.store.cancel_uncreated("attempt-cpu")
        self._open_attempt(
            ResourceKind.CPU,
            retry=RetryPolicy(1, 600, (FailureCategory.TRANSIENT_READ,),
                              max_precreate_retries=1,
                              precreate_retryable_error_codes=(code,)),
            attempt_id="attempt-precreate", job_id="job-precreate",
            pod_name="nebula-precreate-001")
        self.controller._current_quote = lambda _profile, _prior: QuoteObservation(
            ResourceKind.CPU, "cpu-small", 4, 4, 300_000, 0, True,
            ("EU-OTHER-1",), self.now, ONE, 8)

        with self.assertRaises(ExecutionError) as caught:
            self.create()

        self.assertEqual(caught.exception.code, code)
        self.assertEqual(self.client.create_calls, [])
        self.assertEqual(self.store.get_attempt("attempt-precreate")["state"], "cancelled")
        retries = [event for event in self.store.events()
                   if event["entity_type"] == "attempt_retry"]
        self.assertEqual(len(retries), 1)
        self.assertEqual(retries[0]["payload"]["error_code"], code)

    def test_unexpected_project_pod_blocks_create_without_deleting_it(self):
        pod = {"id": "unknown-pod", "name": "nebula-manual-run", "status": "RUNNING"}
        self.client.inventory.append(pod)
        with self.assertRaises(ExecutionError) as caught:
            self.create()
        self.assertEqual(caught.exception.code, "project_resource_already_present")
        self.assertEqual(self.client.create_calls, [])
        self.assertEqual(self.client.inventory, [pod])

    def test_supervisor_identity_and_heartbeat_are_checked_before_claim(self):
        path = self.supervisor_directory / "supervisor.json"
        state = json.loads(path.read_text(encoding="utf-8"))
        state["attempt_sha256"] = "f" * 64
        path.write_text(json.dumps(state), encoding="utf-8")
        with self.assertRaises(ExecutionError) as caught:
            self.create()
        self.assertEqual(caught.exception.code, "supervisor_identity_mismatch")
        self.assertEqual(self.client.create_calls, [])
        self.assertEqual(self.store.get_attempt(self.attempt["attempt_id"])["state"], "cancelled")

    def test_supervisor_is_rechecked_after_claim_before_provider_create(self):
        original_claim = self.store.claim_create
        path = self.supervisor_directory / "supervisor.json"

        def claim_then_stale(attempt_id, **kwargs):
            original_claim(attempt_id, **kwargs)
            state = json.loads(path.read_text(encoding="utf-8"))
            state["heartbeat_epoch"] = self.now - 61
            path.write_text(json.dumps(state), encoding="utf-8")

        self.store.claim_create = claim_then_stale
        with self.assertRaises(ExecutionError) as caught:
            self.create()
        self.assertEqual(caught.exception.code, "supervisor_heartbeat_stale")
        self.assertEqual(self.client.create_calls, [])
        self.assertEqual(self.store.get_attempt(self.attempt["attempt_id"])["state"],
                         "reconciliation_required")

    def test_create_timeout_is_ambiguous_and_never_retried(self):
        self.client.create_error = TimeoutError("synthetic timeout")
        with self.assertRaises(ExecutionError) as caught:
            self.create()
        self.assertEqual(caught.exception.code, "create_response_ambiguous")
        self.assertEqual(len(self.client.create_calls), 1)
        attempt = self.store.get_attempt(self.attempt["attempt_id"])
        self.assertEqual(attempt["state"], "reconciliation_required")
        self.assertEqual(attempt["exposure_micro_usd"], attempt["initial_exposure_micro_usd"])
        with self.assertRaises(ExecutionError):
            self.create()
        self.assertEqual(len(self.client.create_calls), 1)

    def test_malformed_create_response_keeps_exposure_for_reconciliation(self):
        self.client.response = {"id": "pod-created-001", "name": "wrong-name"}
        with self.assertRaises(ExecutionError) as caught:
            self.create()
        self.assertEqual(caught.exception.code, "create_response_invalid")
        self.assertEqual(self.store.get_attempt(self.attempt["attempt_id"])["state"],
                         "reconciliation_required")

    def test_gpu_create_scopes_current_quote_to_cuda_and_region(self):
        self.temp = tempfile.TemporaryDirectory(prefix="store-create-gpu-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.key_path = self.root / "controller.pub"
        self.key_path.write_text(self.public_key + "\n", encoding="utf-8")
        self._open_attempt(ResourceKind.GPU)
        receipt = self.create()
        self.assertEqual(receipt.pod_id, "pod-created-001")
        self.assertEqual(self.client.gpu_queries,
                         [("NVIDIA A40", 1, "12.4")])
        self.assertEqual(self.client.create_calls[0]["gpu"], {
            "id": "NVIDIA A40", "count": 1, "minRamPerGpu": 32,
            "minVcpuCountPerGpu": 8, "minCudaVersion": "12.4",
        })

    def test_store_backed_interactive_ssh_checks_live_resource_before_launch(self):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        started = {}

        class PipeProcess:
            def __init__(self, argv, kwargs):
                started.update(argv=argv, kwargs=kwargs)
                self.stdin = io.BytesIO()
                self.stdout = io.BytesIO(b"response")
                self.returncode = None

            def poll(self):
                return self.returncode

            def wait(self, timeout=None):
                self.returncode = 0
                return 0

            def terminate(self):
                self.returncode = -15

            def kill(self):
                self.returncode = -9

        def popen(argv, **kwargs):
            return PipeProcess(argv, kwargs)

        session = SSHInteractiveProcess(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            private_key, known_hosts, "/tmp/nebula", "worker.py", ["--serve"], 60,
            self.root / "ssh.log", popen=popen)
        try:
            self.assertEqual(session.receive(8, 1), b"response")
            self.assertIn("StrictHostKeyChecking=yes", started["argv"])
            self.assertIn("root@127.0.0.1", started["argv"])
        finally:
            session.terminate()

        self.client.detail["cpu"]["vcpuCount"] = 8
        with self.assertRaises(ExecutionError) as caught:
            SSHInteractiveProcess(
                self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
                private_key, known_hosts, "/tmp/nebula", "worker.py", [], 60,
                self.root / "ssh-mismatch.log",
                popen=lambda *_args, **_kwargs: self.fail("mismatched Pod must not launch SSH"))
        self.assertEqual(caught.exception.code, "attempt_resource_shape_unverified")

        self.client.detail["cpu"]["vcpuCount"] = 4
        self.client.detail["ports"] = ["22/tcp", "8080/http"]
        with self.assertRaises(ExecutionError) as caught:
            SSHInteractiveProcess(
                self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
                private_key, known_hosts, "/tmp/nebula", "worker.py", [], 60,
                self.root / "ssh-ports.log",
                popen=lambda *_args, **_kwargs: self.fail("unexpected exposed port must block SSH"))
        self.assertEqual(caught.exception.code, "attempt_ports_unverified")

    def test_store_backed_upload_launch_and_collection_share_the_verified_target(self):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        worker = b"synthetic worker source"
        source = self.root / "worker.py"
        source.write_bytes(worker)
        uploaded = []
        response_runner = direct_upload_runner()

        def upload_runner(argv, **kwargs):
            uploaded.append((argv, kwargs["input"]))
            return response_runner(argv, **kwargs)

        with patch("runpod_experiments.upload.subprocess.run", upload_runner):
            self.assertEqual(upload_bundle(
                self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
                self.root, {"worker.py": sha256_bytes(worker)}, private_key, known_hosts,
                "/tmp/nebula", runner=upload_runner), 1)
        self.assertEqual(uploaded[1][1], worker)
        self.assertEqual(len(uploaded), 3)
        self.assertIn("root@127.0.0.1", uploaded[0][0])

        large_worker = bytes((index % 233 for index in range(1_000_137)))
        (self.root / "large-worker.py").write_bytes(large_worker)
        uploaded.clear()
        self.assertEqual(upload_bundle(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            self.root, {"large-worker.py": sha256_bytes(large_worker)}, private_key,
            known_hosts, "/tmp/nebula", max_file_bytes=1_100_000,
            max_total_bytes=1_100_000, runner=upload_runner), 1)
        self.assertEqual(len(uploaded), 4)
        self.assertLessEqual(max(len(item[1]) for item in uploaded), 1_000_000)

        uploaded.clear()
        self.assertEqual(upload_bundle(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            self.root, {"large-worker.py": sha256_bytes(large_worker)}, private_key,
            known_hosts, "/tmp/nebula", max_file_bytes=1_100_000,
            max_total_bytes=1_100_000, runner=upload_runner,
            timeout_seconds=1200, chunk_bytes=262_144), 1)
        self.assertEqual(len(uploaded), 6)  # initialize, four chunks and atomic publish
        self.assertTrue(all(len(item[1]) <= 262_144 for item in uploaded[1:-1]))

        launched = {}

        def popen(argv, **kwargs):
            launched.update(argv=argv, kwargs=kwargs)
            return SimpleNamespace(pid=5050)

        process = start_python(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            private_key, known_hosts, "/tmp/nebula", "worker.py", ["--run"], 30,
            self.root / "worker.log", popen=popen)
        self.assertEqual(process.pid, 5050)
        self.assertIn("root@127.0.0.1", launched["argv"])
        self.assertIn("timeout 30 python3 worker.py --run", launched["argv"][-1])

        secret = "synthetic-HF-token-never-in-command-or-log"

        class CapturingInput:
            def __init__(self): self.data = bytearray(); self.closed = False
            def write(self, value): self.data.extend(value); return len(value)
            def flush(self): pass
            def close(self): self.closed = True

        secret_stdin = CapturingInput()
        secret_launch = {}

        def secret_popen(argv, **kwargs):
            secret_launch.update(argv=argv, kwargs=kwargs)
            return SimpleNamespace(pid=5051, stdin=secret_stdin, kill=lambda: None)

        start_python(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            private_key, known_hosts, "/tmp/nebula", "worker.py", ["--run"], 30,
            self.root / "secret-worker.log", secret_environment={"HF_TOKEN": secret},
            popen=secret_popen)
        command_text = " ".join(secret_launch["argv"])
        self.assertNotIn(secret, command_text)
        self.assertIn("python3 -c", secret_launch["argv"][-1])
        self.assertEqual(bytes(secret_stdin.data),
                         b'{"HF_TOKEN":"' + secret.encode() + b'"}')
        self.assertTrue(secret_stdin.closed)
        self.assertEqual(secret_launch["kwargs"]["stdin"], subprocess.PIPE)
        self.assertEqual(secret_launch["kwargs"]["stdout"], subprocess.DEVNULL)
        self.assertEqual(secret_launch["kwargs"]["stderr"], subprocess.DEVNULL)
        self.assertEqual((self.root / "secret-worker.log").read_bytes(), b"")

        class Fetcher:
            def __init__(self, host, port, username, *_args):
                self.endpoint = (host, port, username)

            def __call__(self, _name):
                return b"synthetic result"

        artifacts = ArtifactStore(self.root / "artifacts")
        previous, errors = collect_owned_once(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            artifacts, ["results/out.bin"], private_key, known_hosts, "/tmp/nebula",
            fetcher_type=Fetcher)
        self.assertEqual(errors, {})
        self.assertEqual(previous["results/out.bin"], sha256_bytes(b"synthetic result"))

        from runpod_experiments.ssh import SSHFetcher
        operation_timeouts = []
        with patch.object(
                SSHFetcher, "fetch_limited", autospec=True,
                side_effect=lambda fetcher, _name, _limit:
                    (operation_timeouts.append(fetcher.timeout) or b"deadline result")):
            _previous, errors = collect_owned_once(
                self.client, self.store, self.attempt["attempt_id"],
                self.project.project_id, ArtifactStore(self.root / "deadline-artifacts"),
                ["results/deadline.bin"], private_key, known_hosts, "/tmp/nebula",
                timeout_seconds=600, deadline_epoch=NOW + 7, clock=lambda: NOW)
        self.assertEqual(errors, {})
        self.assertEqual(operation_timeouts, [7])

    def test_store_upload_waits_for_endpoint_under_the_same_timeout(self):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        endpoint = self.client.detail["ssh"].pop("direct")
        (self.root / "worker.py").write_bytes(b"fixture")
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("fixture\n", encoding="utf-8")
        options = (self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
                   self.root, {"worker.py": sha256_bytes(b"fixture")}, self.key_path,
                   known_hosts, "/tmp/nebula")
        elapsed = 0

        def sleep(seconds):
            nonlocal elapsed
            elapsed += seconds
            self.client.detail["ssh"]["direct"] = endpoint

        with patch("runpod_experiments.upload.time.monotonic", side_effect=lambda: elapsed), \
             patch("runpod_experiments.upload.time.sleep", side_effect=sleep) as wait, \
             patch("runpod_experiments.upload.subprocess.run",
                   side_effect=direct_upload_runner()) as ssh:
            self.assertEqual(upload_bundle(*options, timeout_seconds=4, runner=ssh), 1)
            wait.assert_called_once_with(1)
            calls = ssh.call_args_list
            self.assertGreater(len(calls), 1)
            self.assertTrue(all("StrictHostKeyChecking=yes" in call.args[0]
                                for call in calls))
            self.assertEqual([call.kwargs["input"] for call in calls
                              if call.kwargs["input"]], [b"fixture"])
            self.assertTrue(all(call.kwargs["timeout"] == 3 for call in calls))
        self.assertEqual(len(self.client.create_calls), 1)

    def test_store_upload_does_not_retry_after_health_loss_or_use_invalid_endpoint(self):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        (self.root / "worker.py").write_bytes(b"fixture")
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("fixture\n", encoding="utf-8")
        options = (self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
                   self.root, {"worker.py": sha256_bytes(b"fixture")}, self.key_path,
                   known_hosts, "/tmp/nebula")
        elapsed = 0

        def sleep(seconds):
            nonlocal elapsed
            elapsed += seconds

        def check_health():
            if elapsed:
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED, "supervisor_lost")

        with patch("runpod_experiments.upload.time.monotonic", side_effect=lambda: elapsed), \
             patch("runpod_experiments.upload.time.sleep", side_effect=sleep) as wait, \
             patch("runpod_experiments.upload.subprocess.run") as ssh:
            with self.subTest("malformed endpoint"):
                self.client.detail["ssh"]["direct"] = "not an endpoint"
                with self.assertRaisesRegex(ExecutionError, "direct_ssh_endpoint_invalid"):
                    upload_bundle(*options, timeout_seconds=2)
                wait.assert_not_called()

            with self.subTest("terminated Pod"):
                self.client.detail["status"] = "TERMINATED"
                with self.assertRaisesRegex(ExecutionError, "attempt_pod_stopped"):
                    upload_bundle(*options, timeout_seconds=2)
                wait.assert_not_called()

            self.client.detail["status"] = "RUNNING"
            self.client.detail["ssh"].clear()
            with self.subTest("lost supervision"):
                with self.assertRaisesRegex(ExecutionError, "supervisor_lost"):
                    upload_bundle(*options, timeout_seconds=2, transfer_check=check_health)
                wait.assert_called_once_with(1)

            wait.reset_mock()
            with self.subTest("readiness expires"):
                with self.assertRaisesRegex(ExecutionError, "ssh_endpoint_timeout"):
                    upload_bundle(*options, timeout_seconds=2)
                self.assertEqual(wait.call_count, 2)
            ssh.assert_not_called()

    def test_chunked_direct_upload_stops_when_transfer_health_check_fails(self):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        source_root = self.root / "guarded-upload"
        source_root.mkdir()
        payload = bytes((index % 233 for index in range(2_000_123)))
        (source_root / "worker.bin").write_bytes(payload)
        calls = []
        upload_runner = direct_upload_runner(calls)

        def transfer_check():
            if len(calls) >= 2:
                raise RuntimeError("transfer health check failed")

        with self.assertRaisesRegex(RuntimeError, "transfer health check failed"):
            upload_bundle(
                self.client, self.store, self.attempt["attempt_id"],
                self.project.project_id, source_root,
                {"worker.bin": sha256_bytes(payload)}, private_key, known_hosts,
                "/tmp/nebula", max_file_bytes=2_100_000,
                max_total_bytes=2_100_000, runner=upload_runner,
                transfer_check=transfer_check, chunk_bytes=262_144,
                timeout_seconds=7200)

        # The receiver probe and one data append ran; the health check prevented
        # the final atomic publish command.
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(calls[1][1]["input"]), 262_144)
        self.assertTrue(all("ln --" not in call[0][-1] for call in calls))

    def test_store_proxy_route_supports_bounded_upload_and_collection_resolution(self):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        self.client.detail["ssh"]["proxy"] = {
            "host": "ssh.runpod.io", "port": 22, "username": "runpod"}
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[ssh.runpod.io]:22 ssh-ed25519 fixture\n", encoding="utf-8")
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        worker = b"proxy worker source"
        (self.root / "worker.py").write_bytes(worker)
        calls = []

        def proxy_runner(argv, **kwargs):
            calls.append((argv, kwargs))
            request = kwargs["input"]
            match = re.search(rb"(RUNPOD_[A-F0-9]{24})_STATUS:%s", request)
            self.assertIsNotNone(match)
            return SimpleNamespace(stdout=match.group(1) + b"_STATUS:0\n",
                                   stderr=b"", returncode=0)

        self.assertEqual(upload_bundle(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            self.root, {"worker.py": sha256_bytes(worker)}, private_key, known_hosts,
            "/tmp/nebula", ssh_route="proxy", runner=proxy_runner), 1)
        self.assertEqual(len(calls), 1)
        self.assertIn("-tt", calls[0][0])
        self.assertIn("runpod@ssh.runpod.io", calls[0][0])

        large_worker = bytes((index % 241 for index in range(1_000_137)))
        (self.root / "large-worker.py").write_bytes(large_worker)
        calls.clear()
        self.assertEqual(upload_bundle(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            self.root, {"large-worker.py": sha256_bytes(large_worker)}, private_key,
            known_hosts, "/tmp/nebula", max_file_bytes=1_100_000,
            max_total_bytes=1_100_000, ssh_route="proxy", runner=proxy_runner), 1)
        self.assertEqual(len(calls), 4)
        self.assertLess(max(len(call[1]["input"]) for call in calls), 2_000_000)

        class Fetcher:
            def __init__(self, host, port, username, *_args):
                self.endpoint = (host, port, username)

            def __call__(self, _name):
                return b"proxy-result"

        previous, errors = collect_owned_once(
            self.client, self.store, self.attempt["attempt_id"], self.project.project_id,
            ArtifactStore(self.root / "proxy-artifacts"), ["results/out.bin"],
            private_key, known_hosts, "/tmp/nebula", ssh_route="proxy",
            fetcher_type=Fetcher)
        self.assertEqual(errors, {})
        self.assertEqual(previous["results/out.bin"], sha256_bytes(b"proxy-result"))

        from runpod_experiments.proxy_ssh import SSHProxySession
        proxy_settings = []

        def read_proxy_file(session, _remote, *, max_bytes, timeout):
            proxy_settings.append((session.chunk_bytes, timeout))
            return b"configured proxy result"

        with patch.object(SSHProxySession, "read_file", autospec=True,
                          side_effect=read_proxy_file):
            previous, errors = collect_owned_once(
                self.client, self.store, self.attempt["attempt_id"],
                self.project.project_id, ArtifactStore(self.root / "configured-proxy"),
                ["results/configured.bin"], private_key, known_hosts, "/tmp/nebula",
                ssh_route="proxy", timeout_seconds=600, chunk_bytes=262_144,
                deadline_epoch=NOW + 5, clock=lambda: NOW)
        self.assertEqual(errors, {})
        self.assertEqual(previous["results/configured.bin"],
                         sha256_bytes(b"configured proxy result"))
        self.assertEqual(proxy_settings, [(262_144, 5)])

        launched = {}

        def popen(argv, **kwargs):
            launched["argv"] = argv
            return SimpleNamespace(pid=7070)

        self.assertEqual(launch_execution_store(
            self.state_config, self.attempt["attempt_id"], self.project.project_id,
            self.root / "proxy-artifacts", ["results/out.bin"], private_key,
            known_hosts, "/tmp/nebula", ssh_route="proxy", popen=popen).pid, 7070)
        route_index = launched["argv"].index("--ssh-route")
        self.assertEqual(launched["argv"][route_index + 1], "proxy")

    def test_store_serial_engine_runs_one_fake_attempt_and_confirms_cleanup(self):
        self._run_fake_serial_engine_attempt()

    def test_serial_engine_can_stop_its_supervisor_when_controller_exits(self):
        self._run_fake_serial_engine_attempt(stop_supervisor_on_controller_exit=True)

    def test_serial_engine_delivers_approved_secret_only_to_opted_in_workload_launcher(self):
        secret = "synthetic-secret-value-never-persist"
        result, delivered, secret_names, plan = self._run_fake_serial_engine_attempt(
            secret_required=True, secret_value=secret)
        self.assertEqual(result.outcome.operational_status.value, "succeeded")
        self.assertEqual(secret_names, [("HF_TOKEN",)])
        self.assertEqual(delivered, [{"HF_TOKEN": secret}])
        plan_document = encode_document("execution_plan", plan)
        self.assertNotIn(secret.encode(), plan_document)
        self.assertNotIn(secret, repr(self.store.events()))
        self.assertTrue(self.store.verify_event_chain())

    def test_setup_process_poll_failure_still_confirms_provider_cleanup(self):
        result = self._run_fake_serial_engine_attempt(setup_failure="poll")
        self.assertEqual(result.outcome.operational_status.value, "failed")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")

    def test_workload_process_poll_failure_still_requests_stop_and_provider_cleanup(self):
        result = self._run_fake_serial_engine_attempt(workload_failure="poll")
        self.assertEqual(result.outcome.operational_status.value, "failed")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")

    def test_invalid_setup_process_handle_does_not_skip_provider_cleanup(self):
        result = self._run_fake_serial_engine_attempt(setup_failure="invalid")
        self.assertEqual(result.outcome.operational_status.value, "reconciliation_required")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")

    def test_nonzero_setup_exit_stops_before_collector_and_confirms_cleanup(self):
        result = self._run_fake_serial_engine_attempt(setup_failure="nonzero")
        self.assertEqual(result.outcome.operational_status.value, "failed")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")

    def test_setup_timeout_stops_before_collector_and_confirms_cleanup(self):
        result = self._run_fake_serial_engine_attempt(setup_failure="timeout")
        self.assertEqual(result.outcome.operational_status.value, "failed")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")

    def test_setup_process_stop_failure_is_reconciliation_required(self):
        result = self._run_fake_serial_engine_attempt(setup_failure="stop_failure")
        self.assertEqual(result.outcome.operational_status.value, "reconciliation_required")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")

    def test_supervisor_loss_during_setup_stops_before_collector(self):
        result = self._run_fake_serial_engine_attempt(setup_failure="supervisor")
        self.assertEqual(result.outcome.operational_status.value, "failed")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")

    def _run_fake_serial_engine_attempt(self, *, setup_failure=None, workload_failure=None,
                                        secret_required=False, secret_value=None,
                                        stop_supervisor_on_controller_exit=False):
        collector_limits = {}
        supervisor_calls = []
        supervisor_processes = []
        self.store.cancel_uncreated(self.attempt["attempt_id"])
        worker = b"synthetic serial worker"
        setup = b"synthetic reviewed setup script"
        transfer = TransferManifest((
            ManifestFile("worker.py", sha256_bytes(worker), len(worker), TransferDirection.UPLOAD),
            ManifestFile("setup.py", sha256_bytes(setup), len(setup), TransferDirection.UPLOAD),
            ManifestFile("results.json", ZERO, 0, TransferDirection.DOWNLOAD),
        ), 4096, 8192)
        job_id, attempt_id, pod_name = "job-serial-engine", "attempt-engine", "nebula-engine-001"
        approval = (replace(self.plan.approval, approval_id="approval-secret-bound",
                            secret_environment_names=("HF_TOKEN",))
                    if secret_required else self.plan.approval)
        plan = replace(self.plan, job_id=job_id, transfers=transfer, approval=approval)
        attempt_plan = replace(
            self.attempt_plan, attempt_id=attempt_id, job_id=job_id,
            approval_id=approval.approval_id,
            request_sha256=pod_create_request_sha256(
                plan.provisioning, self.attempt_plan.selected_resource, REGION, pod_name))
        self.store.reserve_attempt(plan, attempt_plan, pod_name)
        attempt = self.store.get_attempt(attempt_id)
        self.assertEqual(attempt["state"], "reserved")

        source_root = self.root / "serial-source"
        source_root.mkdir()
        (source_root / "worker.py").write_bytes(worker)
        (source_root / "setup.py").write_bytes(setup)

        def create_pod(request):
            receipt = SimpleNamespace(pod_id="pod-engine-001", pod_name=request["name"])
            self.set_live_cpu_detail(receipt)
            self.client.inventory = [{"id": receipt.pod_id, "name": receipt.pod_name,
                                      "status": "RUNNING"}]
            return {"id": receipt.pod_id, "name": receipt.pod_name}

        def delete_pod(pod_id):
            self.assertEqual(pod_id, "pod-engine-001")
            self.client.inventory = []
            self.client.detail["status"] = "TERMINATED"
            return {"deleted": True}

        self.client._create_pod = create_pod
        self.client._delete_pod = delete_pod

        def supervisor_launcher(_config, selected_attempt, project_id, directory, **kwargs):
            supervisor_calls.append(kwargs)
            directory = Path(directory)
            directory.mkdir(parents=True, exist_ok=True)
            monitor = StoreCleanupMonitor(
                self.client, self.store, selected_attempt, project_id,
                clock=lambda: self.now)
            owner = self

            class FakeSupervisor:
                pid = os.getpid()
                returncode = None

                def poll(self):
                    if self.returncode is not None:
                        return self.returncode
                    if not getattr(self, "ready", False):
                        monitor.client.pods()
                    stop = (directory / "stop.request").exists()
                    outcome = monitor.observe(stop=stop)
                    self.ready = True
                    state = {
                        "ready": True, "stopping": monitor.stopping,
                        "terminated": outcome == "terminated",
                        "pid": self.pid, "attempt_id": selected_attempt,
                        "project_id": project_id,
                        "deadline_epoch": attempt["deadline_epoch"],
                        "attempt_sha256": attempt["attempt_sha256"],
                        "policy_sha256": monitor.policy_sha256,
                        "heartbeat_epoch": owner.now,
                    }
                    (directory / "supervisor.json").write_text(
                        json.dumps(state) + "\n", encoding="utf-8")
                    if outcome in ("terminated", "not_created"):
                        self.returncode = 0
                    return self.returncode

            process = FakeSupervisor()
            process.stdin = io.BytesIO()
            supervisor_processes.append(process)
            return process

        class Collector:
            def poll(self):
                return None

            def wait(self, timeout=None):
                return 0

        def collector_launcher(*_args, **kwargs):
            if setup_failure is not None:
                self.fail("collector must not start after setup failure")
            collector_limits.update(kwargs)
            return Collector()

        upload_limits = {}

        def uploader(*_args, **kwargs):
            upload_limits.update(kwargs)
            kwargs["transfer_check"]()
            self.now = attempt["deadline_epoch"] - 5
            return 1

        process_launches = []
        workload_processes = []
        delivered_secrets = []

        def process_launcher(*args, **kwargs):
            process_launches.append((args[7], tuple(args[8]), args[9]))
            if args[7] == "worker.py" and "secret_environment" in kwargs:
                delivered_secrets.append(dict(kwargs["secret_environment"]))
            if setup_failure is not None and args[7] == "setup.py":
                if setup_failure == "invalid":
                    return object()
                class SetupFailureProcess:
                    polls = 0

                    def poll(self):
                        self.polls += 1
                        if setup_failure == "poll" and self.polls == 1:
                            return None
                        if setup_failure == "poll":
                            raise OSError("synthetic local process query failure")
                        if setup_failure == "nonzero":
                            return 17
                        if setup_failure == "stop_failure":
                            return 17 if self.polls == 1 else None
                        if setup_failure == "supervisor":
                            supervisors[0].returncode = 17
                        return None

                    def terminate(self):
                        if setup_failure == "stop_failure":
                            raise OSError("synthetic terminate failure")
                        self.terminated = True

                    def wait(self, timeout=None):
                        return 0

                    def kill(self):
                        if setup_failure == "stop_failure":
                            raise OSError("synthetic kill failure")
                        self.killed = True

                return SetupFailureProcess()
            if workload_failure == "poll" and args[7] == "worker.py":
                class WorkloadPollFailureProcess:
                    returncode = None
                    terminated = False

                    def poll(self):
                        raise OSError("synthetic workload process status unavailable")

                    def terminate(self):
                        self.terminated = True
                        self.returncode = -15

                    def wait(self, timeout=None):
                        return self.returncode

                    def kill(self):
                        self.returncode = -9

                process = WorkloadPollFailureProcess()
                workload_processes.append(process)
                return process
            return SimpleNamespace(returncode=0, poll=lambda: 0)

        process_launcher.supports_ephemeral_secrets = True

        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config,
            supervisor_launcher=supervisor_launcher,
            collector_launcher=collector_launcher,
            uploader=uploader,
            process_launcher=process_launcher,
            stop_supervisor_on_controller_exit=stop_supervisor_on_controller_exit,
            clock=lambda: self.now, sleep=lambda _duration: None)
        workload = AttemptWorkload(
            source_root, self.root / "id_ed25519", self.root / "known_hosts",
            "/tmp/nebula", "worker.py", (), 30, ("results.json",),
            self.root / "serial-artifacts", upload_timeout_seconds=7200,
            upload_chunk_bytes=262_144, collection_timeout_seconds=600,
            collection_chunk_bytes=262_144, setup_script="setup.py",
            setup_arguments=("--verify-archive",),
            setup_timeout_seconds=1 if setup_failure == "timeout" else 900,
            secret_environment_names=("HF_TOKEN",) if secret_required else ())
        self.assertTrue(self.key_path.is_file())
        (self.root / "id_ed25519").write_bytes(b"private-key-fixture")
        (self.root / "known_hosts").write_text(
            "[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")
        result = engine.run_attempt(
            plan, attempt_id, workload, local_public_key_path=self.key_path,
            secret_provider=(lambda names: ({name: secret_value for name in names})
                             if secret_required else None),
            cleanup_timeout_seconds=3)
        self.assertEqual(supervisor_calls, [
            {"stop_on_controller_exit": True}
            if stop_supervisor_on_controller_exit else {}])
        self.assertTrue(supervisor_processes[0].stdin.closed)
        if secret_required:
            return result, delivered_secrets, [workload.secret_environment_names], plan
        if workload_failure == "poll":
            self.assertEqual(len(workload_processes), 1)
            self.assertTrue(workload_processes[0].terminated)
        if setup_failure is not None:
            self.assertEqual(result.pod_id, "pod-engine-001")
            self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
            expected_timeout = 1 if setup_failure == "timeout" else 5
            self.assertEqual(process_launches, [
                ("setup.py", ("--verify-archive",), expected_timeout)])
            stages = [event.stage for event in result.stage_events]
            self.assertNotIn("collector", stages)
            self.assertNotIn("workload", stages)
            return result
        if workload_failure == "poll":
            self.assertEqual(result.pod_id, "pod-engine-001")
            self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
            self.assertEqual(result.outcome.cleanup_status.value, "confirmed")
            return result
        self.assertEqual(result.pod_id, "pod-engine-001",
                         msg=f"{result.outcome}; stages={result.stage_events}; "
                             f"events={[(e['entity_type'], e['event_type'], e['entity_id']) for e in self.store.events()]}")
        self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
        self.assertEqual(result.outcome.operational_status.value, "succeeded",
                         msg=f"{result.outcome}; stages={result.stage_events}; "
                             f"attempt={self.store.get_attempt(attempt_id)}")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")
        self.assertEqual(result.outcome.scientific_verdict.value, "not_evaluated")
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt_id))
        self.assertEqual(result.stage_events[-1].stage, "cleanup")
        self.assertEqual(result.stage_events[-1].status.value, "succeeded")
        self.assertEqual(collector_limits["max_file_bytes"], plan.transfers.max_file_bytes)
        self.assertEqual(collector_limits["max_total_bytes"], plan.transfers.max_total_bytes)
        self.assertEqual(collector_limits["per_file_limits"], {"results.json": 0})
        self.assertEqual(upload_limits["timeout_seconds"], 7200)
        self.assertEqual(upload_limits["chunk_bytes"], 262_144)
        self.assertEqual(collector_limits["timeout_seconds"], 600)
        self.assertEqual(collector_limits["chunk_bytes"], 262_144)
        self.assertEqual(process_launches, [
            ("setup.py", ("--verify-archive",), 5), ("worker.py", (), 5)])
        stages = [event.stage for event in result.stage_events]
        self.assertLess(stages.index("setup"), stages.index("collector"))
        self.assertLess(stages.index("collector"), stages.index("workload"))

    def test_serial_workload_transfer_settings_are_finite_and_bounded(self):
        root = self.root
        kwargs = dict(
            source_root=root, key_file=root / "key", known_hosts=root / "hosts",
            remote_root="/work", script="worker.py", arguments=(),
            timeout_seconds=30, result_names=("result.json",),
            artifact_directory=root / "artifacts")
        for field, value in (("upload_timeout_seconds", 7201),
                             ("collection_timeout_seconds", 0),
                             ("upload_chunk_bytes", 1_000_001),
                             ("collection_chunk_bytes", True),
                             ("setup_timeout_seconds", 3601),
                             ("setup_script", "../setup.py"),
                             ("setup_arguments", ("--orphaned",))):
            with self.subTest(field=field), self.assertRaises(ValueError):
                AttemptWorkload(**kwargs, **{field: value})

    def test_serial_engine_stops_before_workload_when_supervisor_exits_during_upload(self):
        self.store.cancel_uncreated(self.attempt["attempt_id"])
        worker = b"synthetic upload-failure worker"
        transfer = TransferManifest((
            ManifestFile("worker.py", sha256_bytes(worker), len(worker), TransferDirection.UPLOAD),
            ManifestFile("result.json", ZERO, 0, TransferDirection.DOWNLOAD),
        ), 4096, 8192)
        job_id, attempt_id, pod_name = (
            "job-upload-supervisor-failure", "attempt-upload-supervisor-failure",
            "nebula-upload-failure-001")
        plan = replace(self.plan, job_id=job_id, transfers=transfer)
        attempt_plan = replace(
            self.attempt_plan, attempt_id=attempt_id, job_id=job_id,
            request_sha256=pod_create_request_sha256(
                plan.provisioning, self.attempt_plan.selected_resource, REGION, pod_name))
        self.store.reserve_attempt(plan, attempt_plan, pod_name)
        attempt = self.store.get_attempt(attempt_id)

        source_root = self.root / "upload-failure-source"
        source_root.mkdir()
        (source_root / "worker.py").write_bytes(worker)

        def create_pod(request):
            receipt = SimpleNamespace(pod_id="pod-upload-failure", pod_name=request["name"])
            self.set_live_cpu_detail(receipt)
            self.client.inventory = [{"id": receipt.pod_id, "name": receipt.pod_name,
                                      "status": "RUNNING"}]
            return {"id": receipt.pod_id, "name": receipt.pod_name}

        def delete_pod(pod_id):
            self.assertEqual(pod_id, "pod-upload-failure")
            self.client.inventory = []
            self.client.detail["status"] = "TERMINATED"
            return {"deleted": True}

        self.client._create_pod = create_pod
        self.client._delete_pod = delete_pod
        supervisors = []

        def supervisor_launcher(_config, selected_attempt, project_id, directory):
            directory = Path(directory)
            directory.mkdir(parents=True, exist_ok=True)
            monitor = StoreCleanupMonitor(
                self.client, self.store, selected_attempt, project_id,
                clock=lambda: self.now)
            owner = self

            class FakeSupervisor:
                pid = 8080 + len(supervisors)
                returncode = None
                ready = False

                def poll(self):
                    if self.returncode is not None:
                        return self.returncode
                    if not self.ready:
                        monitor.client.pods()
                    outcome = monitor.observe(stop=(directory / "stop.request").exists())
                    current = owner.store.get_attempt(selected_attempt)
                    state = {
                        "ready": True, "stopping": monitor.stopping,
                        "terminated": outcome == "terminated", "pid": self.pid,
                        "attempt_id": selected_attempt, "project_id": project_id,
                        "deadline_epoch": current["deadline_epoch"],
                        "attempt_sha256": current["attempt_sha256"],
                        "policy_sha256": monitor.policy_sha256,
                        "heartbeat_epoch": owner.now,
                    }
                    (directory / "supervisor.json").write_text(
                        json.dumps(state) + "\n", encoding="utf-8")
                    self.ready = True
                    if outcome in ("terminated", "not_created"):
                        self.returncode = 0
                    return self.returncode

            supervisor = FakeSupervisor()
            supervisors.append(supervisor)
            return supervisor

        def uploader(*_args, **kwargs):
            kwargs["transfer_check"]()
            supervisors[0].returncode = 17
            kwargs["transfer_check"]()
            self.fail("a dead supervisor must stop the upload")

        workload_launches = []

        def process_launcher(*_args, **_kwargs):
            workload_launches.append(True)
            return SimpleNamespace(returncode=0, poll=lambda: 0)

        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config,
            supervisor_launcher=supervisor_launcher,
            collector_launcher=lambda *_args, **_kwargs: self.fail(
                "collector must not start after failed upload"),
            uploader=uploader, process_launcher=process_launcher,
            clock=lambda: self.now, sleep=lambda _duration: None)
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")
        workload = AttemptWorkload(
            source_root, private_key, known_hosts, "/tmp/nebula", "worker.py", (),
            30, ("result.json",), self.root / "upload-failure-artifacts")

        result = engine.run_attempt(
            plan, attempt_id, workload, local_public_key_path=self.key_path,
            cleanup_timeout_seconds=3)

        self.assertEqual(workload_launches, [])
        self.assertEqual(len(supervisors), 2)  # cleanup restarts the failed supervisor once
        self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
        self.assertEqual(result.outcome.operational_status, OperationalStatus.RECONCILIATION_REQUIRED)
        self.assertEqual(result.outcome.cleanup_status, CleanupStatus.CONFIRMED)
        upload_failure = next(
            event for event in result.stage_events
            if event.stage == "upload" and event.status is StageStatus.FAILED)
        self.assertEqual(upload_failure.error_code, "supervisor_process_exited")
        self.assertFalse(any(event.stage in ("collector", "workload")
                             for event in result.stage_events))

    def test_serial_engine_rejects_upload_that_returns_after_attempt_deadline(self):
        self.store.cancel_uncreated(self.attempt["attempt_id"])
        worker = b"synthetic deadline worker"
        transfer = TransferManifest((
            ManifestFile("worker.py", sha256_bytes(worker), len(worker), TransferDirection.UPLOAD),
            ManifestFile("result.json", ZERO, 0, TransferDirection.DOWNLOAD),
        ), 4096, 8192)
        job_id, attempt_id, pod_name = (
            "job-upload-deadline", "attempt-upload-deadline", "nebula-upload-deadline")
        plan = replace(self.plan, job_id=job_id, transfers=transfer)
        attempt_plan = replace(
            self.attempt_plan, attempt_id=attempt_id, job_id=job_id,
            request_sha256=pod_create_request_sha256(
                plan.provisioning, self.attempt_plan.selected_resource, REGION, pod_name))
        self.store.reserve_attempt(plan, attempt_plan, pod_name)
        attempt = self.store.get_attempt(attempt_id)

        source_root = self.root / "upload-deadline-source"
        source_root.mkdir()
        (source_root / "worker.py").write_bytes(worker)
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")

        def supervisor_launcher(_config, selected_attempt, project_id, directory):
            directory = Path(directory)
            directory.mkdir(parents=True, exist_ok=True)
            current = self.store.get_attempt(selected_attempt)
            policy_sha256 = sha256_bytes(encode_document(
                "project_policy", self.store.project_policy_for_attempt(selected_attempt)))
            supervisor = SimpleNamespace(pid=8280, returncode=None, poll=lambda: None)
            (directory / "supervisor.json").write_text(json.dumps({
                "ready": True, "stopping": False, "terminated": False,
                "pid": supervisor.pid, "attempt_id": selected_attempt,
                "project_id": project_id, "deadline_epoch": current["deadline_epoch"],
                "attempt_sha256": current["attempt_sha256"],
                "policy_sha256": policy_sha256, "heartbeat_epoch": self.now,
            }) + "\n", encoding="utf-8")
            return supervisor

        owner = self

        class Controller:
            def create(self, selected_attempt, _supervisor, _directory, _public_key):
                current = owner.store.get_attempt(selected_attempt)
                quote = owner.store.selected_quote_for_attempt(selected_attempt)
                owner.store.record_create_preflight_checked(
                    selected_attempt, quote, owner.key_fingerprint,
                    current["attempt_sha256"])
                owner.store.claim_create(selected_attempt)
                owner.store.bind_pod(selected_attempt, "pod-upload-deadline", pod_name)

        def controller_factory(*_args, **_kwargs):
            return Controller()

        def uploader(*_args, **_kwargs):
            # Simulate an injected uploader that does not call transfer_check
            # after a slow operation; the engine must guard its return boundary.
            self.now = attempt["deadline_epoch"]
            return 1

        def fake_cleanup(attempt_snapshot, *_args, **_kwargs):
            selected_attempt = attempt_snapshot["attempt_id"]
            current = self.store.get_attempt(selected_attempt)
            self.store.request_stop(selected_attempt)
            self.store.confirm_termination(
                selected_attempt, current["pod_id"], ZERO)
            return CleanupStatus.CONFIRMED

        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config,
            supervisor_launcher=supervisor_launcher,
            collector_launcher=lambda *_args, **_kwargs: self.fail(
                "collector must not start after the attempt deadline"),
            create_controller_factory=controller_factory,
            uploader=uploader,
            process_launcher=lambda *_args, **_kwargs: self.fail(
                "workload must not start after the attempt deadline"),
            clock=lambda: self.now)
        engine._cleanup = fake_cleanup
        workload = AttemptWorkload(
            source_root, private_key, known_hosts, "/tmp/nebula", "worker.py", (),
            30, ("result.json",), self.root / "upload-deadline-artifacts")

        result = engine.run_attempt(
            plan, attempt_id, workload, local_public_key_path=self.key_path,
            cleanup_timeout_seconds=3)

        self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
        self.assertEqual(result.outcome.operational_status,
                         OperationalStatus.RECONCILIATION_REQUIRED)
        upload_failure = next(
            event for event in result.stage_events
            if event.stage == "upload" and event.status is StageStatus.FAILED)
        self.assertEqual(upload_failure.error_code, "attempt_deadline_reached")
        self.assertFalse(any(event.stage in ("collector", "workload")
                             for event in result.stage_events))

    def test_serial_engine_stops_workload_at_attempt_deadline(self):
        self.store.cancel_uncreated(self.attempt["attempt_id"])
        worker = b"synthetic workload-deadline worker"
        transfer = TransferManifest((
            ManifestFile("worker.py", sha256_bytes(worker), len(worker), TransferDirection.UPLOAD),
            ManifestFile("result.json", ZERO, 0, TransferDirection.DOWNLOAD),
        ), 4096, 8192)
        job_id, attempt_id, pod_name = (
            "job-workload-deadline", "attempt-workload-deadline", "nebula-workload-deadline")
        plan = replace(self.plan, job_id=job_id, transfers=transfer)
        attempt_plan = replace(
            self.attempt_plan, attempt_id=attempt_id, job_id=job_id,
            request_sha256=pod_create_request_sha256(
                plan.provisioning, self.attempt_plan.selected_resource, REGION, pod_name))
        self.store.reserve_attempt(plan, attempt_plan, pod_name)
        attempt = self.store.get_attempt(attempt_id)

        source_root = self.root / "workload-deadline-source"
        source_root.mkdir()
        (source_root / "worker.py").write_bytes(worker)
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")

        def supervisor_launcher(_config, selected_attempt, project_id, directory):
            directory = Path(directory)
            directory.mkdir(parents=True, exist_ok=True)
            current = self.store.get_attempt(selected_attempt)
            policy_sha256 = sha256_bytes(encode_document(
                "project_policy", self.store.project_policy_for_attempt(selected_attempt)))
            supervisor = SimpleNamespace(pid=8380, returncode=None, poll=lambda: None)
            (directory / "supervisor.json").write_text(json.dumps({
                "ready": True, "stopping": False, "terminated": False,
                "pid": supervisor.pid, "attempt_id": selected_attempt,
                "project_id": project_id, "deadline_epoch": current["deadline_epoch"],
                "attempt_sha256": current["attempt_sha256"],
                "policy_sha256": policy_sha256, "heartbeat_epoch": self.now,
            }) + "\n", encoding="utf-8")
            return supervisor

        owner = self

        class Controller:
            def create(self, selected_attempt, _supervisor, _directory, _public_key):
                current = owner.store.get_attempt(selected_attempt)
                quote = owner.store.selected_quote_for_attempt(selected_attempt)
                owner.store.record_create_preflight_checked(
                    selected_attempt, quote, owner.key_fingerprint,
                    current["attempt_sha256"])
                owner.store.claim_create(selected_attempt)
                owner.store.bind_pod(selected_attempt, "pod-workload-deadline", pod_name)

        def controller_factory(*_args, **_kwargs):
            return Controller()

        def uploader(*_args, **kwargs):
            kwargs["transfer_check"]()
            return 1

        class Collector:
            def poll(self):
                return None

            def wait(self, timeout=None):
                return 0

        class WorkloadProcess:
            def poll(self):
                return None

        def process_launcher(*_args, **_kwargs):
            self.now = attempt["deadline_epoch"]
            return WorkloadProcess()

        def fake_cleanup(attempt_snapshot, *_args, **_kwargs):
            selected_attempt = attempt_snapshot["attempt_id"]
            current = self.store.get_attempt(selected_attempt)
            self.store.request_stop(selected_attempt)
            self.store.confirm_termination(
                selected_attempt, current["pod_id"], ZERO)
            return CleanupStatus.CONFIRMED

        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config,
            supervisor_launcher=supervisor_launcher,
            collector_launcher=lambda *_args, **_kwargs: Collector(),
            create_controller_factory=controller_factory, uploader=uploader,
            process_launcher=process_launcher, clock=lambda: self.now)
        engine._cleanup = fake_cleanup
        workload = AttemptWorkload(
            source_root, private_key, known_hosts, "/tmp/nebula", "worker.py", (),
            30, ("result.json",), self.root / "workload-deadline-artifacts")

        result = engine.run_attempt(
            plan, attempt_id, workload, local_public_key_path=self.key_path,
            cleanup_timeout_seconds=3)

        self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
        self.assertEqual(result.outcome.operational_status,
                         OperationalStatus.RECONCILIATION_REQUIRED)
        workload_failure = next(
            event for event in result.stage_events
            if event.stage == "workload" and event.status is StageStatus.FAILED)
        self.assertEqual(workload_failure.error_code, "attempt_deadline_reached")

    def test_serial_engine_stops_workload_when_collector_exits(self):
        self.store.cancel_uncreated(self.attempt["attempt_id"])
        worker = b"synthetic collector-failure worker"
        transfer = TransferManifest((
            ManifestFile("worker.py", sha256_bytes(worker), len(worker), TransferDirection.UPLOAD),
            ManifestFile("result.json", ZERO, 0, TransferDirection.DOWNLOAD),
        ), 4096, 8192)
        job_id, attempt_id, pod_name = (
            "job-collector-workload-failure", "attempt-collector-workload-failure",
            "nebula-collector-failure-001")
        plan = replace(self.plan, job_id=job_id, transfers=transfer)
        attempt_plan = replace(
            self.attempt_plan, attempt_id=attempt_id, job_id=job_id,
            request_sha256=pod_create_request_sha256(
                plan.provisioning, self.attempt_plan.selected_resource, REGION, pod_name))
        self.store.reserve_attempt(plan, attempt_plan, pod_name)
        attempt = self.store.get_attempt(attempt_id)

        source_root = self.root / "collector-failure-source"
        source_root.mkdir()
        (source_root / "worker.py").write_bytes(worker)

        def create_pod(request):
            receipt = SimpleNamespace(pod_id="pod-collector-failure", pod_name=request["name"])
            self.set_live_cpu_detail(receipt)
            self.client.inventory = [{"id": receipt.pod_id, "name": receipt.pod_name,
                                      "status": "RUNNING"}]
            return {"id": receipt.pod_id, "name": receipt.pod_name}

        def delete_pod(pod_id):
            self.assertEqual(pod_id, "pod-collector-failure")
            self.client.inventory = []
            self.client.detail["status"] = "TERMINATED"
            return {"deleted": True}

        self.client._create_pod = create_pod
        self.client._delete_pod = delete_pod
        supervisors = []

        def supervisor_launcher(_config, selected_attempt, project_id, directory):
            directory = Path(directory)
            directory.mkdir(parents=True, exist_ok=True)
            monitor = StoreCleanupMonitor(
                self.client, self.store, selected_attempt, project_id,
                clock=lambda: self.now)
            owner = self

            class FakeSupervisor:
                pid = 8180 + len(supervisors)
                returncode = None
                ready = False

                def poll(self):
                    if self.returncode is not None:
                        return self.returncode
                    if not self.ready:
                        monitor.client.pods()
                    outcome = monitor.observe(stop=(directory / "stop.request").exists())
                    current = owner.store.get_attempt(selected_attempt)
                    state = {
                        "ready": True, "stopping": monitor.stopping,
                        "terminated": outcome == "terminated", "pid": self.pid,
                        "attempt_id": selected_attempt, "project_id": project_id,
                        "deadline_epoch": current["deadline_epoch"],
                        "attempt_sha256": current["attempt_sha256"],
                        "policy_sha256": monitor.policy_sha256,
                        "heartbeat_epoch": owner.now,
                    }
                    (directory / "supervisor.json").write_text(
                        json.dumps(state) + "\n", encoding="utf-8")
                    self.ready = True
                    if outcome in ("terminated", "not_created"):
                        self.returncode = 0
                    return self.returncode

            supervisor = FakeSupervisor()
            supervisors.append(supervisor)
            return supervisor

        class Collector:
            returncode = None

            def poll(self):
                return self.returncode

            def wait(self, timeout=None):
                return self.returncode or 0

        collectors = []

        def collector_launcher(*_args, **_kwargs):
            collector = Collector()
            collectors.append(collector)
            return collector

        def uploader(*_args, **kwargs):
            kwargs["transfer_check"]()
            return 1

        class WorkloadProcess:
            returncode = None
            terminated = False

            def poll(self):
                return self.returncode

            def terminate(self):
                self.terminated = True
                self.returncode = -15

            def wait(self, timeout=None):
                return self.returncode

            def kill(self):
                self.returncode = -9

        workload_processes = []

        def process_launcher(*_args, **_kwargs):
            self.assertEqual(len(collectors), 1)
            collectors[0].returncode = 17
            process = WorkloadProcess()
            workload_processes.append(process)
            return process

        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config,
            supervisor_launcher=supervisor_launcher,
            collector_launcher=collector_launcher, uploader=uploader,
            process_launcher=process_launcher, clock=lambda: self.now,
            sleep=lambda _duration: None)
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")
        workload = AttemptWorkload(
            source_root, private_key, known_hosts, "/tmp/nebula", "worker.py", (),
            30, ("result.json",), self.root / "collector-failure-artifacts")

        result = engine.run_attempt(
            plan, attempt_id, workload, local_public_key_path=self.key_path,
            cleanup_timeout_seconds=3)

        self.assertEqual(len(collectors), 1)
        self.assertEqual(len(workload_processes), 1)
        self.assertTrue(workload_processes[0].terminated)
        self.assertEqual(len(supervisors), 1)
        self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
        self.assertEqual(result.outcome.operational_status, OperationalStatus.FAILED)
        self.assertEqual(result.outcome.cleanup_status, CleanupStatus.CONFIRMED)
        workload_failure = next(
            event for event in result.stage_events
            if event.stage == "workload" and event.status is StageStatus.FAILED)
        self.assertEqual(workload_failure.error_code, "collector_process_exited")

    def test_serial_engine_drives_bounded_interactive_workload_under_supervision(self):
        self.store.cancel_uncreated(self.attempt["attempt_id"])
        worker = b"synthetic interactive worker"
        transfer = TransferManifest((
            ManifestFile("worker.py", sha256_bytes(worker), len(worker), TransferDirection.UPLOAD),
            ManifestFile("results.json", ZERO, 0, TransferDirection.DOWNLOAD),
        ), 4096, 8192)
        plan = replace(self.plan, job_id="job-interactive", transfers=transfer)
        attempt_id, pod_name = "attempt-interactive", "nebula-interactive-001"
        attempt_plan = replace(
            self.attempt_plan, attempt_id=attempt_id, job_id=plan.job_id,
            request_sha256=pod_create_request_sha256(
                plan.provisioning, self.attempt_plan.selected_resource, REGION, pod_name))
        self.store.reserve_attempt(plan, attempt_plan, pod_name)
        attempt = self.store.get_attempt(attempt_id)
        source_root = self.root / "interactive-source"
        source_root.mkdir()
        (source_root / "worker.py").write_bytes(worker)

        def create_pod(request):
            receipt = SimpleNamespace(pod_id="pod-interactive-001", pod_name=request["name"])
            self.set_live_cpu_detail(receipt)
            self.client.inventory = [{"id": receipt.pod_id, "name": receipt.pod_name,
                                      "status": "RUNNING"}]
            return {"id": receipt.pod_id, "name": receipt.pod_name}

        def delete_pod(pod_id):
            self.assertEqual(pod_id, "pod-interactive-001")
            self.client.inventory = []
            self.client.detail["status"] = "TERMINATED"
            return {"deleted": True}

        self.client._create_pod = create_pod
        self.client._delete_pod = delete_pod

        def supervisor_launcher(_config, selected_attempt, project_id, directory):
            directory = Path(directory)
            directory.mkdir(parents=True, exist_ok=True)
            monitor = StoreCleanupMonitor(
                self.client, self.store, selected_attempt, project_id,
                clock=lambda: self.now)
            owner = self

            class FakeSupervisor:
                pid = os.getpid()
                returncode = None

                def poll(self):
                    if self.returncode is not None:
                        return self.returncode
                    if not getattr(self, "ready", False):
                        monitor.client.pods()
                    stop = (directory / "stop.request").exists()
                    outcome = monitor.observe(stop=stop)
                    self.ready = True
                    state = {
                        "ready": True, "stopping": monitor.stopping,
                        "terminated": outcome == "terminated", "pid": self.pid,
                        "attempt_id": selected_attempt, "project_id": project_id,
                        "deadline_epoch": attempt["deadline_epoch"],
                        "attempt_sha256": attempt["attempt_sha256"],
                        "policy_sha256": monitor.policy_sha256,
                        "heartbeat_epoch": owner.now,
                    }
                    (directory / "supervisor.json").write_text(
                        json.dumps(state) + "\n", encoding="utf-8")
                    if outcome in ("terminated", "not_created"):
                        self.returncode = 0
                    return self.returncode

            return FakeSupervisor()

        class Collector:
            def poll(self):
                return None

            def wait(self, timeout=None):
                return 0

        def launch_interactive(*args, **kwargs):
            def local_subprocess(argv, **process_options):
                self.assertIn("StrictHostKeyChecking=yes", argv)
                helper = (
                    "import sys; "
                    "assert sys.stdin.buffer.read(7) == b'request'; "
                    "sys.stdout.buffer.write(b'ack'); sys.stdout.buffer.flush(); "
                    "sys.stdin.buffer.read()"
                )
                return subprocess.Popen([sys.executable, "-c", helper], **process_options)

            process = SSHInteractiveProcess(*args, **kwargs, popen=local_subprocess)
            self.addCleanup(process.terminate)
            return process

        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config,
            supervisor_launcher=supervisor_launcher,
            collector_launcher=lambda *_args, **_kwargs: Collector(),
            uploader=lambda *_args, **_kwargs: 1,
            interactive_process_factory=launch_interactive,
            clock=lambda: self.now)
        workload = AttemptWorkload(
            source_root, self.root / "id_ed25519", self.root / "known_hosts",
            "/tmp/nebula", "worker.py", (), 30, ("results.json",),
            self.root / "interactive-artifacts")
        (self.root / "id_ed25519").write_bytes(b"private-key-fixture")
        (self.root / "known_hosts").write_text(
            "[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")
        received = {}

        def drive(session):
            session.send(b"request")
            received["response"] = session.receive(3)
            session.close_stdin()

        result = engine.run_attempt(
            plan, attempt_id, workload,
            local_public_key_path=self.key_path,
            interactive_driver=InteractiveDriver(drive, 64, 10),
            cleanup_timeout_seconds=3)

        self.assertEqual(result.outcome.operational_status.value, "succeeded",
                         [(event.stage, event.error_code) for event in result.stage_events
                          if event.status is StageStatus.FAILED])
        self.assertEqual(received["response"], b"ack")
        self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt_id))

    def test_serial_job_retries_only_after_a_clean_terminal_attempt(self):
        self.store.cancel_uncreated(self.attempt["attempt_id"])
        retry_scope = replace(self.scope, approval_id="approval-retry", max_attempts=2)
        plan = replace(
            self.plan, job_id="job-retry", approval=retry_scope,
            retry=RetryPolicy(2, 120, (FailureCategory.TRANSIENT_READ,), 1, 2))
        attempt_one = replace(
            self.attempt_plan, attempt_id="attempt-retry-1", job_id=plan.job_id,
            approval_id=retry_scope.approval_id, attempt_number=1,
            request_sha256=pod_create_request_sha256(
                plan.provisioning, self.attempt_plan.selected_resource, REGION,
                "nebula-retry-001"))
        self.store.reserve_attempt(plan, attempt_one, "nebula-retry-001")
        attempt_two = replace(
            attempt_one, attempt_id="attempt-retry-2", attempt_number=2,
            request_sha256=pod_create_request_sha256(
                plan.provisioning, attempt_one.selected_resource, REGION,
                "nebula-retry-002"))
        workload = AttemptWorkload(
            self.root, self.key_path, self.key_path, "/work", "worker.py", (),
            30, ("result.bin",), self.root / "retry-artifacts")
        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config,
            monotonic=lambda: 100.0, sleep=lambda _duration: None)
        attempts_run = []
        reservations = []

        def fail_before_create(_plan, selected_attempt, _workload, **_kwargs):
            attempts_run.append(selected_attempt)
            self.store.cancel_uncreated(selected_attempt)
            outcome = ExecutionOutcome(
                OperationalStatus.FAILED, ScientificVerdict.NOT_EVALUATED,
                CleanupStatus.NOT_REQUIRED, BillingStatus.NOT_APPLICABLE,
                FailureCategory.TRANSIENT_READ)
            return SerialAttemptResult(selected_attempt, None, outcome, ())

        def reserve_next(number, prior_result):
            reservations.append((number, prior_result.attempt_id))
            self.assertEqual(number, 2)
            self.store.reserve_attempt(plan, attempt_two, "nebula-retry-002")
            return "attempt-retry-2", workload

        with patch.object(engine, "run_attempt", side_effect=fail_before_create):
            result = engine.run_job(
                plan, "attempt-retry-1", workload, reserve_next=reserve_next,
                local_public_key_path=self.key_path)
        self.assertEqual(attempts_run, ["attempt-retry-1", "attempt-retry-2"])
        self.assertEqual(reservations, [(2, "attempt-retry-1")])
        self.assertEqual(result.stop_reason, "attempt_limit_reached")
        self.assertEqual(len(result.attempt_results), 2)
        self.assertEqual(self.store.get_attempt("attempt-retry-2")["state"], "cancelled")

    def _recover_with_interrupted_stage(self, interrupted_stage):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        self.client.inventory = [{"id": receipt.pod_id, "name": receipt.pod_name,
                                  "status": "RUNNING"}]

        def delete_pod(pod_id):
            self.assertEqual(pod_id, receipt.pod_id)
            self.client.inventory = []
            self.client.detail["status"] = "TERMINATED"
            return {"deleted": True}

        self.client._delete_pod = delete_pod
        attempt_id = self.attempt["attempt_id"]
        completed_before = ("supervisor", "create")
        if interrupted_stage in ("setup", "collector"):
            completed_before += ("upload",)
        if interrupted_stage == "collector":
            completed_before += ("setup",)
        for stage in completed_before:
            self.store.append_stage_event(attempt_id, stage, StageStatus.STARTED)
            self.store.append_stage_event(attempt_id, stage, StageStatus.SUCCEEDED)
        self.store.append_stage_event(attempt_id, interrupted_stage, StageStatus.STARTED)

        attempt_directory = (self.state_config.state_root / self.project.project_id / attempt_id)
        supervisor_directory = attempt_directory / "supervisor"
        stop_path = supervisor_directory / "stop.request"
        collector_directory = attempt_directory / "collector"
        collector_log = collector_directory / "collection-process.log"
        if interrupted_stage == "collector":
            collector_directory.mkdir(parents=True, exist_ok=True)
            collector_log.touch()

        monitor = StoreCleanupMonitor(
            self.client, self.store, attempt_id, self.project.project_id,
            clock=lambda: self.now)
        ticks = [0.0]

        def recovery_sleep(duration):
            ticks[0] += duration
            self.now += 1
            if interrupted_stage == "collector" and (collector_directory / "collection.stop").exists():
                (collector_directory / "collection.json").write_text(json.dumps({
                    "attempt_id": attempt_id, "stopping": True,
                }) + "\n", encoding="utf-8")
            observation = monitor.observe(stop=stop_path.exists())
            current = self.store.get_attempt(attempt_id)
            state = {
                "ready": True, "stopping": monitor.stopping,
                "terminated": observation == "terminated", "pid": self.process.pid,
                "attempt_id": attempt_id, "project_id": self.project.project_id,
                "deadline_epoch": current["deadline_epoch"],
                "attempt_sha256": current["attempt_sha256"],
                "policy_sha256": monitor.policy_sha256,
                "heartbeat_epoch": self.now,
            }
            (supervisor_directory / "supervisor.json").write_text(
                json.dumps(state) + "\n", encoding="utf-8")

        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config, clock=lambda: self.now,
            monotonic=lambda: ticks[0], sleep=recovery_sleep)
        result = engine.recover_attempt(
            self.plan, attempt_id, cleanup_timeout_seconds=10,
            collector_timeout_seconds=1)
        self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")
        failed_event = next(
            event for event in result.stage_events
            if event.stage == interrupted_stage and event.status is StageStatus.FAILED)
        self.assertEqual(failed_event.error_code, "controller_restarted_stage_not_replayed")
        self.assertEqual(len(self.client.create_calls), 1)
        self.assertFalse(any(event.stage == "workload" for event in result.stage_events))
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt_id))
        return result

    def test_controller_restart_during_upload_closes_stage_and_does_not_replay(self):
        result = self._recover_with_interrupted_stage("upload")
        self.assertEqual(result.outcome.operational_status.value, "reconciliation_required")

    def test_controller_restart_during_setup_closes_stage_and_does_not_replay(self):
        result = self._recover_with_interrupted_stage("setup")
        self.assertEqual(result.outcome.operational_status.value, "reconciliation_required")

    def test_controller_restart_during_collector_waits_for_stop_and_does_not_replay(self):
        result = self._recover_with_interrupted_stage("collector")
        self.assertEqual(result.outcome.operational_status.value, "reconciliation_required")

    def test_controller_restart_recovery_stops_without_replaying_workload(self):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        self.client.inventory = [{"id": receipt.pod_id, "name": receipt.pod_name,
                                  "status": "RUNNING"}]

        def delete_pod(pod_id):
            self.assertEqual(pod_id, receipt.pod_id)
            self.client.inventory = []
            self.client.detail["status"] = "TERMINATED"
            return {"deleted": True}

        self.client._delete_pod = delete_pod
        attempt_id = self.attempt["attempt_id"]
        for stage in ("supervisor", "create", "upload", "collector"):
            self.store.append_stage_event(attempt_id, stage, StageStatus.STARTED)
            self.store.append_stage_event(attempt_id, stage, StageStatus.SUCCEEDED)
        self.store.append_stage_event(attempt_id, "workload", StageStatus.STARTED)
        attempt_directory = (self.state_config.state_root / self.project.project_id / attempt_id)
        supervisor_directory = attempt_directory / "supervisor"
        stop_path = supervisor_directory / "stop.request"
        monitor = StoreCleanupMonitor(
            self.client, self.store, attempt_id, self.project.project_id,
            clock=lambda: self.now)
        ticks = [0.0]

        def recovery_sleep(duration):
            ticks[0] += duration
            self.now += 1
            stop = stop_path.exists()
            observation = monitor.observe(stop=stop)
            supervisor_state = {
                "ready": True, "stopping": monitor.stopping,
                "terminated": observation == "terminated", "pid": self.process.pid,
                "attempt_id": attempt_id, "project_id": self.project.project_id,
                "deadline_epoch": self.attempt["deadline_epoch"],
                "attempt_sha256": self.attempt["attempt_sha256"],
                "policy_sha256": monitor.policy_sha256,
                "heartbeat_epoch": self.now,
            }
            (supervisor_directory / "supervisor.json").write_text(
                json.dumps(supervisor_state) + "\n", encoding="utf-8")

        engine = SerialExecutionEngine(
            self.client, self.store, self.state_config, clock=lambda: self.now,
            monotonic=lambda: ticks[0], sleep=recovery_sleep)
        result = engine.recover_attempt(
            self.plan, attempt_id, cleanup_timeout_seconds=10,
            collector_timeout_seconds=1)
        self.assertEqual(self.store.get_attempt(attempt_id)["state"], "terminated")
        self.assertEqual(result.outcome.operational_status.value, "reconciliation_required")
        self.assertEqual(result.outcome.cleanup_status.value, "confirmed")
        workload_failure = next(
            event for event in reversed(result.stage_events)
            if event.stage == "workload" and event.status is StageStatus.FAILED)
        self.assertEqual(workload_failure.failure_category,
                         FailureCategory.RECONCILIATION_REQUIRED)
        self.assertEqual(result.stage_events[-1].stage, "cleanup")
        self.assertEqual(result.stage_events[-1].status, StageStatus.SUCCEEDED)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt_id))

    def test_detached_store_collector_binds_allowlist_store_and_attempt(self):
        receipt = self.create()
        self.set_live_cpu_detail(receipt)
        known_hosts = self.root / "known_hosts"
        known_hosts.write_text("[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")
        private_key = self.root / "id_ed25519"
        private_key.write_bytes(b"private-key-fixture")
        artifact_directory = self.root / "artifacts"
        names = ["results/out.bin"]
        launched = {}

        def popen(argv, **kwargs):
            launched.update(argv=argv, kwargs=kwargs)
            return SimpleNamespace(pid=6060)

        process = launch_execution_store(
            self.state_config, self.attempt["attempt_id"], self.project.project_id,
            artifact_directory, names, private_key, known_hosts, "/tmp/nebula",
            max_file_bytes=64, max_total_bytes=96,
            per_file_limits={"results/out.bin": 32}, timeout_seconds=600,
            chunk_bytes=262_144, popen=popen)
        self.assertEqual(process.pid, 6060)
        self.assertIn("--store-root", launched["argv"])
        collector_directory = (self.state_config.state_root / self.project.project_id /
                               self.attempt["attempt_id"] / "collector")
        names_path = collector_directory / "collection-allowlist.json"
        self.assertEqual(json.loads(names_path.read_text(encoding="utf-8")), names)
        limits_path = collector_directory / "collection-limits.json"
        self.assertEqual(json.loads(limits_path.read_text(encoding="utf-8")), {
            "schema_version": 1,
            "max_file_bytes": 64, "max_total_bytes": 96,
            "per_file_limits": {"results/out.bin": 32},
            "collection_timeout_seconds": 600,
            "collection_chunk_bytes": 262_144})
        with self.assertRaisesRegex(ValueError, "limits differ"):
            launch_execution_store(
                self.state_config, self.attempt["attempt_id"], self.project.project_id,
                artifact_directory, names, private_key, known_hosts, "/tmp/nebula",
                max_file_bytes=64, max_total_bytes=96,
                per_file_limits={"results/out.bin": 32}, timeout_seconds=601,
                chunk_bytes=262_144, popen=popen)
        with self.assertRaises(ValueError):
            launch_execution_store(
                self.state_config, self.attempt["attempt_id"], self.project.project_id,
                artifact_directory, ["different.bin"], private_key, known_hosts,
                "/tmp/nebula", popen=popen)

        from runpod_experiments import collection_process as entry
        from runpod_experiments.ssh import SSHFetcher
        argv = launched["argv"]
        cli = ["collector", *argv[argv.index("--store-root"):]]
        original_collect_loop = entry.collect_loop
        collected_settings = {}

        def one_collection(*args, **kwargs):
            collected_settings.update(kwargs)
            return original_collect_loop(*args, max_polls=1, **kwargs)

        with patch.object(entry.RunPodClient, "from_config", return_value=self.client), \
             patch.object(entry, "collect_loop", side_effect=one_collection), \
             patch.object(SSHFetcher, "fetch_limited", return_value=b"stored-result"), \
             patch("sys.argv", cli):
            entry.main()
        manifest = artifact_directory / "manifest.jsonl"
        self.assertTrue(manifest.is_file())
        self.assertEqual(json.loads(manifest.read_text(encoding="utf-8").splitlines()[0])["name"],
                         "results/out.bin")
        self.assertEqual(collected_settings["timeout_seconds"], 600)
        self.assertEqual(collected_settings["chunk_bytes"], 262_144)
        saved_limits = json.loads(limits_path.read_text(encoding="utf-8"))
        saved_limits["schema_version"] = 99
        limits_path.write_text(json.dumps(saved_limits), encoding="utf-8")
        with patch("sys.argv", cli), self.assertRaisesRegex(ValueError, "unsupported schema"):
            entry.main()

    def test_missing_region_or_changed_quote_blocks_create(self):
        self.client.cpu_offer = lambda *_args: {
            "id": "cpu-small", "price": {"securePerVcpu": 0.076},
            "ramGbPerVcpu": 2, "vcpu": {"min": 4, "max": 4},
            "availability": "HIGH",
            "dataCenters": [{"id": "US-TEST-1", "availability": "HIGH"}],
        }
        with self.assertRaises(ExecutionError) as caught:
            self.create()
        self.assertIn(caught.exception.code,
                      {"preflight_quote_mismatch", "selected_region_not_available"})
        self.assertEqual(self.client.create_calls, [])

    def test_parallel_engine_runs_two_grouped_children_with_isolated_cleanup(self):
        self.store.cancel_uncreated(self.attempt["attempt_id"])
        now = self.now
        project = replace(self.project, max_active_resources=2)
        policy_hash = sha256_bytes(encode_document("project_policy", project))
        profile = ResourceProfile(
            ResourceKind.CPU, "cpu-small", 300_000, (REGION,),
            "sha256:" + ZERO, 20, 4, 8)
        worker = b"synthetic parallel worker"
        transfer = TransferManifest((
            ManifestFile("worker.py", sha256_bytes(worker), len(worker),
                         TransferDirection.UPLOAD),
            ManifestFile("results.json", ZERO, 0, TransferDirection.DOWNLOAD),
        ), 4096, 8192)
        approval_ids = ("parallel-left-approval", "parallel-right-approval")
        group = AdmissionGroupScope(
            "parallel-pair", project.project_id, "TEST-HOST", ZERO, ONE, "2" * 64,
            4_000_000, 700_000, 600, now + 1200, 2, approval_ids)
        plans, attempts, names, workloads = [], [], [], []
        private_key = self.root / "id_ed25519"
        known_hosts = self.root / "known_hosts"
        private_key.write_bytes(b"synthetic private key fixture")
        known_hosts.write_text(
            "[127.0.0.1]:2222 ssh-ed25519 fixture\n", encoding="utf-8")

        for label, approval_id in zip(("left", "right"), approval_ids):
            job_id = "parallel-job-" + label
            pod_name = "nebula-parallel-" + label
            approval = ApprovalScope(
                approval_id, project.project_id, "TEST-HOST", ZERO, policy_hash,
                ONE, "2" * 64, 2_000_000, 400_000, 600, 1, now + 1200, 1)
            plan = ExecutionPlan(
                job_id, project, approval, "a" * 40, "3" * 64, "4" * 64,
                "5" * 64, (profile,),
                PodProvisioningSpec("runpod/base@sha256:" + ZERO, ("22/tcp",)),
                transfer, RetryPolicy(1, 600, (FailureCategory.TRANSIENT_READ,)))
            quote = QuoteObservation(
                ResourceKind.CPU, profile.resource_id, 4, 4,
                profile.hourly_micro_usd, 0, True, (REGION,), now - 1, ONE, 8)
            attempt_id = "parallel-attempt-" + label
            attempt = AttemptPlan(
                attempt_id, job_id, approval_id, 1,
                pod_create_request_sha256(plan.provisioning, profile, REGION, pod_name),
                sha256_bytes(encode_document("quote_observation", quote)), quote,
                policy_hash, plan.source_sha256, plan.config_sha256,
                plan.package_sha256, profile, REGION, 300, 60, now, now + 360)
            self.store.reserve_attempt(plan, attempt, pod_name, admission_group=group)
            source_root = self.root / ("parallel-source-" + label)
            source_root.mkdir()
            (source_root / "worker.py").write_bytes(worker)
            workload = AttemptWorkload(
                source_root, private_key, known_hosts, "/tmp/nebula", "worker.py",
                (), 30, ("results.json",), self.root / ("parallel-artifacts-" + label))
            plans.append(plan)
            attempts.append(attempt)
            names.append(pod_name)
            workloads.append(workload)

        class FakeParallelClient:
            def __init__(inner_self):
                inner_self.lock = threading.RLock()
                inner_self.inventory = {}
                inner_self.details = {}
                inner_self.create_calls = []
                inner_self.delete_calls = []
                inner_self.keys = frozenset({self.key_fingerprint})

            def pods(inner_self):
                with inner_self.lock:
                    return [dict(item) for item in inner_self.inventory.values()]

            def pod(inner_self, pod_id):
                with inner_self.lock:
                    return dict(inner_self.details[pod_id])

            def cpu_offer(inner_self, resource_id, vcpu_count):
                return {
                    "id": resource_id,
                    "price": {"securePerVcpu": 0.075},
                    "ramGbPerVcpu": 2,
                    "vcpu": {"min": vcpu_count, "max": vcpu_count},
                    "availability": "HIGH",
                    "dataCenters": [{"id": REGION, "availability": "HIGH"}],
                }

            def ssh_key_fingerprints(inner_self):
                return inner_self.keys

            def _create_pod(inner_self, request):
                with inner_self.lock:
                    inner_self.create_calls.append(dict(request))
                    label = request["name"].rsplit("-", 1)[-1]
                    pod_id = "pod-parallel-" + label
                    detail = {
                        "id": pod_id, "name": request["name"], "status": "RUNNING",
                        "cost": 0.3, "cloud": "SECURE", "disk": 20,
                        "dataCenterId": REGION,
                        "image": "runpod/base@sha256:" + ZERO, "mounts": {},
                        "cpu": {"id": "cpu-small", "vcpuCount": 4, "memory": 8},
                        "ports": ["22/tcp"],
                        "ssh": {"direct": {"host": "127.0.0.1", "port": 2222,
                                              "username": "root"}},
                    }
                    inner_self.details[pod_id] = detail
                    inner_self.inventory[pod_id] = {
                        "id": pod_id, "name": request["name"], "status": "RUNNING"}
                    return {"id": pod_id, "name": request["name"]}

            def _delete_pod(inner_self, pod_id):
                with inner_self.lock:
                    inner_self.delete_calls.append(pod_id)
                    inner_self.inventory.pop(pod_id, None)
                    inner_self.details[pod_id]["status"] = "TERMINATED"
                    return {"deleted": True}

        client = FakeParallelClient()
        supervisor_instances = {}
        next_pid = iter((8101, 8102))
        left_attempt_id = attempts[0].attempt_id

        def supervisor_launcher(_config, attempt_id, project_id, directory):
            directory = Path(directory)
            directory.mkdir(parents=True, exist_ok=True)
            if attempt_id == attempts[1].attempt_id:
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline:
                    record = self.store.get_attempt(left_attempt_id)
                    if record["state"] == "active" and record["pod_id"]:
                        break
                    time.sleep(0.005)
                else:
                    raise TimeoutError("first grouped child did not become active")
            monitor = StoreCleanupMonitor(
                client, self.store, attempt_id, project_id, clock=lambda: now)
            attempt_record = self.store.get_attempt(attempt_id)
            policy_digest = self.store.project_policy_sha256_for_attempt(attempt_id)

            class FakeSupervisor:
                pid = next(next_pid)
                returncode = None

                def poll(inner_process):
                    if inner_process.returncode is not None:
                        return inner_process.returncode
                    outcome = monitor.observe(
                        stop=(directory / "stop.request").exists())
                    state = {
                        "ready": True, "stopping": monitor.stopping,
                        "terminated": outcome == "terminated", "pid": inner_process.pid,
                        "attempt_id": attempt_id, "project_id": project_id,
                        "deadline_epoch": attempt_record["deadline_epoch"],
                        "attempt_sha256": attempt_record["attempt_sha256"],
                        "policy_sha256": policy_digest, "heartbeat_epoch": now,
                    }
                    (directory / "supervisor.json").write_text(
                        json.dumps(state) + "\n", encoding="utf-8")
                    if outcome in ("terminated", "not_created"):
                        inner_process.returncode = 0
                    return inner_process.returncode

            supervisor = FakeSupervisor()
            supervisor_instances[attempt_id] = (supervisor, monitor)
            return supervisor

        class FakeCollector:
            def poll(inner_self):
                return None

            def wait(inner_self, timeout=None):
                return 0

        workload_gate = threading.Barrier(2)

        def process_launcher(_client, _store, attempt_id, *_args, **_kwargs):
            workload_gate.wait(timeout=10)
            returncode = 17 if attempt_id == attempts[0].attempt_id else 0
            return SimpleNamespace(returncode=returncode,
                                   poll=lambda: returncode)

        engine = SerialExecutionEngine(
            client, self.store, self.state_config,
            supervisor_launcher=supervisor_launcher,
            create_controller_factory=StoreCreateController,
            collector_launcher=lambda *_args, **_kwargs: FakeCollector(),
            uploader=lambda *args, **kwargs: (kwargs["transfer_check"]() or 1),
            process_launcher=process_launcher,
            clock=lambda: now, sleep=lambda delay: time.sleep(min(delay, 0.005)))
        runner = ParallelExecutionEngine(engine, self.store)
        jobs = tuple(
            ParallelJob(plan, attempt.attempt_id, workload, self.key_path,
                        cleanup_timeout_seconds=5)
            for plan, attempt, workload in zip(plans, attempts, workloads))

        result = runner.run_group(group, jobs)

        self.assertEqual(len(result.outcomes), 2)
        self.assertTrue(all(item.result is not None for item in result.outcomes))
        left_result = result.outcomes[0].result.attempt_results[0]
        right_result = result.outcomes[1].result.attempt_results[0]
        self.assertEqual(left_result.outcome.operational_status,
                         OperationalStatus.FAILED)
        self.assertEqual(left_result.outcome.failure_category,
                         FailureCategory.WORKLOAD_FAILURE)
        self.assertEqual(right_result.outcome.operational_status,
                         OperationalStatus.SUCCEEDED)
        self.assertEqual(left_result.outcome.cleanup_status, CleanupStatus.CONFIRMED)
        self.assertEqual(right_result.outcome.cleanup_status, CleanupStatus.CONFIRMED)
        self.assertEqual({self.store.get_attempt(item.attempt_id)["state"]
                          for item in attempts}, {"terminated"})
        self.assertEqual({call["name"] for call in client.create_calls}, set(names))
        self.assertEqual(set(client.delete_calls),
                         {"pod-parallel-left", "pod-parallel-right"})
        self.assertEqual(len(client.delete_calls), 2)
        self.assertEqual(set(supervisor_instances),
                         {item.attempt_id for item in attempts})
        self.assertIsNot(supervisor_instances[attempts[0].attempt_id][1],
                         supervisor_instances[attempts[1].attempt_id][1])
        self.assertTrue(self.store.verify_event_chain())


if __name__ == "__main__":
    unittest.main()
