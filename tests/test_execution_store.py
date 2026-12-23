import os
from contextlib import closing
from dataclasses import replace
from pathlib import Path
import json
import sqlite3
import subprocess
import sys
import tempfile
import time
from types import ModuleType
import threading
import unittest
import uuid
import zipfile
from unittest.mock import patch

from runpod_experiments.contracts import (
    AdmissionGroupScope, ApprovalScope, AttemptPlan, BillingObservation, BillingStatus,
    CleanupStatus, ExecutionOutcome, ExecutionPlan, ContractError, FailureCategory,
    ManifestFile, OperationalStatus, PodProvisioningSpec, ProjectPolicy,
    QuoteObservation, ResourceKind, ResourceProfile, RetryPolicy, ScientificVerdict, StageStatus,
    TransferDirection, TransferManifest,
    canonical_json_bytes, encode_document, sha256_bytes,
)
from runpod_experiments.collection_process import launch_execution_store as launch_collector
from runpod_experiments.errors import ExecutionError
from runpod_experiments.execution_store import (
    ExecutionStore, NO_APPROVAL_EXPIRY_SQL_EPOCH,
    SERIAL_STORE_SCHEMA_VERSION, STORE_SCHEMA_VERSION,
    _execution_plan_matches_document, _project_policy_digest,
    _source_corrected_retry_policy_compatible,
    _source_corrected_transfer_compatible,
    _project_policy_from_payload,
)
from runpod_experiments.parallel_engine import (
    ParallelExecutionEngine, ParallelJob, ParallelJobOutcome,
)
from runpod_experiments.serial_engine import (
    AttemptWorkload, SerialAttemptResult, SerialJobResult, SerialExecutionEngine,
)
from runpod_experiments.guarded_project_api import GuardedProjectApiClient
from runpod_experiments.ownership import request_delete_for_store_attempt
from runpod_experiments.provider import ProviderAdapter
from runpod_experiments.provider_factory import provider_client_for_attempt
from runpod_experiments.runpod import ProviderError
from runpod_experiments.resource_policy import resource_profile_violation
from runpod_experiments.create_spec import pod_create_request_sha256
from runpod_experiments.state_config import StateStoreConfig
from runpod_experiments.staging import reclaim_upload_staging
from runpod_experiments.supervision import StoreCleanupMonitor, run_supervisor
from runpod_experiments.supervisor_process import launch_execution_store


ZERO = "0" * 64
ONE = "1" * 64
SOURCE = "a" * 64
CONFIG = "b" * 64
PACKAGE = "c" * 64
COMMIT = "d" * 40


def plan_for(now: int, *, max_total: int = 1_000_000, max_slots: int = 1,
             approval_slots: int | None = None, max_hourly: int = 700_000,
             hourly_rate: int = 300_000, approval_id: str = "approval-one",
             job_id: str = "research-job", gpu: bool = False,
             max_precreate_retries: int = 0,
             precreate_retryable_error_codes: tuple[str, ...] = (),
             max_source_corrected_retries: int = 0) -> ExecutionPlan:
    project = ProjectPolicy("synthetic-nebula", ("nebula-",), ZERO,
                            ("TEST-HOST",), max_active_resources=max_slots)
    approval = ApprovalScope(
        approval_id, project.project_id, "TEST-HOST", ZERO,
        sha256_bytes(encode_document("project_policy", project)), ONE, "2" * 64,
        max_total, max_hourly, 3600, 3, now + 7200,
        max_slots if approval_slots is None else approval_slots)
    resource = ResourceProfile(
        ResourceKind.GPU if gpu else ResourceKind.CPU,
        "gpu-small" if gpu else "cpu-small", hourly_rate, ("EU-TEST-1",),
        "sha256:" + ZERO, 20, 8 if gpu else 4, 16 if gpu else 8,
        1 if gpu else 0, 24 if gpu else 0, "12.8" if gpu else None)
    provisioning = PodProvisioningSpec("runpod/base@sha256:" + ZERO, ("22/tcp",))
    return ExecutionPlan(
        job_id, project, approval, COMMIT, SOURCE, CONFIG, PACKAGE,
        (resource,), provisioning, TransferManifest((), 1024, 4096),
        RetryPolicy(3, 3600, (FailureCategory.TRANSIENT_READ,
                               FailureCategory.VERIFIED_CAPACITY_REJECTION),
                    max_precreate_retries=max_precreate_retries,
                    precreate_retryable_error_codes=precreate_retryable_error_codes,
                    max_source_corrected_retries=max_source_corrected_retries))


def attempt_for(plan: ExecutionPlan, attempt_id: str, number: int, now: int) -> AttemptPlan:
    resource = plan.resource_options[0]
    units = resource.gpu_count if resource.kind is ResourceKind.GPU else resource.cpu_count
    memory = resource.gpu_memory_gb if resource.kind is ResourceKind.GPU else resource.memory_gb
    quote = QuoteObservation(
        resource.kind, resource.resource_id, units, units,
        resource.hourly_micro_usd, 0, True, resource.region_ids, now - 1, ONE,
        memory, resource.minimum_cuda)
    return AttemptPlan(
        attempt_id, plan.job_id, plan.approval.approval_id, number,
        pod_create_request_sha256(plan.provisioning, resource,
                                  resource.region_ids[0], pod_name(number)),
        sha256_bytes(encode_document("quote_observation", quote)), quote,
        sha256_bytes(encode_document("project_policy", plan.project)),
        plan.source_sha256, plan.config_sha256, plan.package_sha256,
        resource, resource.region_ids[0],
        1200, 60, now - 1, now + 1800)


def pod_name(number: int) -> str:
    return f"nebula-run-{number}"


def prepare_test_preflight(store: ExecutionStore, attempt_id: str) -> None:
    attempt = store.get_attempt(attempt_id)
    quote = store.selected_quote_for_attempt(attempt_id)
    store.record_create_preflight_checked(
        attempt_id, quote, ZERO, attempt["attempt_sha256"])


class ExecutionStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="execution-store-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.now = int(time.time())
        self.plan = plan_for(self.now)
        self.path = self.root / "execution.sqlite"
        self.store = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                    controller_host="TEST-HOST", clock=lambda: self.now)

    def reserve(self, number=1, *, plan=None):
        plan = plan or self.plan
        attempt = attempt_for(plan, f"attempt-{number}", number, self.now)
        exposure = self.store.reserve_attempt(plan, attempt, pod_name(number))
        return attempt, exposure

    def claim_after_preflight(self, attempt_id):
        prepare_test_preflight(self.store, attempt_id)
        self.store.claim_create(attempt_id)

    def test_only_typed_cancelled_no_create_failure_allows_one_extra_reservation(self):
        code = "selected_region_not_available"
        plan = plan_for(
            self.now, max_precreate_retries=1,
            precreate_retryable_error_codes=(code,))
        for number in (1, 2, 3):
            attempt, _ = self.reserve(number, plan=plan)
            self.store.cancel_uncreated(attempt.attempt_id)
        prior = self.store.get_attempt("attempt-3")
        self.store.record_precreate_failure(
            "attempt-3", code, failure_category=FailureCategory.RESOURCE_MISMATCH,
            evidence_sha256=ONE, plan=plan)

        extra, _ = self.reserve(4, plan=plan)
        self.assertEqual(extra.attempt_number, 4)
        self.assertTrue(self.store.verify_event_chain())
        self.assertEqual(self.store.get_attempt("attempt-3"), prior)
        with self.assertRaises(ContractError):
            self.reserve(5, plan=plan)

    def test_extra_reservation_rejects_missing_or_mismatched_precreate_proof(self):
        code = "selected_region_not_available"
        plan = plan_for(
            self.now, max_precreate_retries=1,
            precreate_retryable_error_codes=(code,))
        for number in (1, 2, 3):
            attempt, _ = self.reserve(number, plan=plan)
            self.store.cancel_uncreated(attempt.attempt_id)
        with self.assertRaises(ExecutionError) as missing:
            self.reserve(4, plan=plan)
        self.assertEqual(missing.exception.code, "precreate_retry_evidence_missing")
        with self.assertRaises(ExecutionError) as wrong:
            self.store.record_precreate_failure(
                "attempt-3", "different_failure",
                failure_category=FailureCategory.RESOURCE_MISMATCH,
                evidence_sha256=ONE, plan=plan)
        self.assertEqual(wrong.exception.code, "precreate_retry_not_approved_by_plan")

    def test_source_corrected_retry_requires_failed_cleaned_attempt_and_new_source(self):
        plan = replace(
            plan_for(self.now, max_source_corrected_retries=1),
            transfers=TransferManifest((
                ManifestFile("bootstrap.py", "1" * 64, 12, TransferDirection.UPLOAD),
                ManifestFile("result.json", "2" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        for number in (1, 2):
            attempt, _ = self.reserve(number, plan=plan)
            self.store.cancel_uncreated(attempt.attempt_id)
        attempt, _ = self.reserve(3, plan=plan)
        self.claim_after_preflight(attempt.attempt_id)
        self.store.bind_pod(attempt.attempt_id, "pod-3", pod_name(3))
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.STARTED)
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.SUCCEEDED)
        self.store.append_stage_event(attempt.attempt_id, "workload", StageStatus.STARTED)
        self.store.append_stage_event(
            attempt.attempt_id, "workload", StageStatus.FAILED,
            failure_category=FailureCategory.WORKLOAD_FAILURE,
            error_code="workload_exit_nonzero")
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.STARTED)
        self.store.request_stop(attempt.attempt_id)
        self.store.confirm_termination(attempt.attempt_id, "pod-3", ONE)
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.SUCCEEDED)

        corrected = replace(
            plan, source_commit="e" * 40, source_sha256="f" * 64,
            transfers=TransferManifest((
                ManifestFile("bootstrap.py", "3" * 64, 18, TransferDirection.UPLOAD),
                ManifestFile("result.json", "4" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        prior_payload = json.loads(encode_document("execution_plan", plan))["payload"]
        self.assertTrue(_source_corrected_transfer_compatible(prior_payload, corrected))
        with self.assertRaises(ExecutionError) as unchanged:
            self.store.record_source_corrected_failure(attempt.attempt_id, plan, "9" * 64)
        self.assertEqual(unchanged.exception.code, "source_corrected_retry_scope_mismatch")
        altered_retry = replace(
            corrected, retry=replace(corrected.retry, initial_backoff_ms=500))
        with self.assertRaises(ExecutionError) as changed_policy:
            self.store.record_source_corrected_failure(
                attempt.attempt_id, altered_retry, "9" * 64)
        self.assertEqual(changed_policy.exception.code, "source_corrected_retry_scope_mismatch")
        expanded_manifest = replace(
            corrected, transfers=TransferManifest((
                ManifestFile("bootstrap.py", "3" * 64, 18, TransferDirection.UPLOAD),
                ManifestFile("private.bin", "5" * 64, 8, TransferDirection.UPLOAD),
                ManifestFile("result.json", "4" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        self.assertFalse(_source_corrected_transfer_compatible(
            prior_payload, expanded_manifest))
        with self.assertRaises(ExecutionError) as widened_manifest:
            self.store.record_source_corrected_failure(
                attempt.attempt_id, expanded_manifest, "9" * 64)
        self.assertEqual(widened_manifest.exception.code, "source_corrected_retry_scope_mismatch")
        self.store.record_source_corrected_failure(attempt.attempt_id, corrected, "9" * 64)
        retry = attempt_for(corrected, "attempt-4", 4, self.now)
        self.store.reserve_attempt(corrected, retry, pod_name(4))
        self.assertEqual(self.store.get_attempt("attempt-4")["state"], "reserved")
        self.assertTrue(self.store.verify_event_chain())
        with self.assertRaises(ExecutionError) as ineligible:
            self.store.record_source_corrected_failure("attempt-4", corrected, "8" * 64)
        self.assertEqual(ineligible.exception.code,
                         "source_corrected_retry_workload_not_eligible")

    def test_source_corrected_retry_accepts_only_the_additive_legacy_policy_field(self):
        prior = plan_for(self.now)
        prior_payload = json.loads(encode_document("execution_plan", prior))["payload"]
        prior_payload["retry"].pop("max_source_corrected_retries")
        corrected = replace(
            prior, retry=replace(prior.retry, max_source_corrected_retries=1))
        self.assertTrue(_source_corrected_retry_policy_compatible(prior_payload, corrected))
        changed_backoff = replace(
            corrected, retry=replace(corrected.retry, initial_backoff_ms=500))
        self.assertFalse(_source_corrected_retry_policy_compatible(
            prior_payload, changed_backoff))

    def test_source_corrected_retry_accepts_confirmed_supervisor_state_unavailable(self):
        plan = replace(
            plan_for(self.now, max_source_corrected_retries=1),
            transfers=TransferManifest((
                ManifestFile("bootstrap.py", "1" * 64, 12, TransferDirection.UPLOAD),
                ManifestFile("result.json", "2" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        for number in (1, 2):
            attempt, _ = self.reserve(number, plan=plan)
            self.store.cancel_uncreated(attempt.attempt_id)
        attempt, _ = self.reserve(3, plan=plan)
        self.claim_after_preflight(attempt.attempt_id)
        self.store.bind_pod(attempt.attempt_id, "pod-3", pod_name(3))
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.STARTED)
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.SUCCEEDED)
        self.store.append_stage_event(attempt.attempt_id, "workload", StageStatus.STARTED)
        self.store.append_stage_event(
            attempt.attempt_id, "workload", StageStatus.FAILED,
            failure_category=FailureCategory.RECONCILIATION_REQUIRED,
            error_code="supervisor_state_unavailable")
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.STARTED)
        self.store.request_stop(attempt.attempt_id)
        self.store.confirm_termination(attempt.attempt_id, "pod-3", ONE)
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.SUCCEEDED)

        corrected = replace(
            plan, source_commit="e" * 40, source_sha256="f" * 64,
            transfers=TransferManifest((
                ManifestFile("bootstrap.py", "3" * 64, 18, TransferDirection.UPLOAD),
                ManifestFile("result.json", "4" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        self.store.record_source_corrected_failure(attempt.attempt_id, corrected, "9" * 64)
        retry = attempt_for(corrected, "attempt-4", 4, self.now)
        self.store.reserve_attempt(corrected, retry, pod_name(4))
        self.assertEqual(self.store.get_attempt("attempt-4")["state"], "reserved")
        self.assertTrue(self.store.verify_event_chain())

    def test_source_corrected_retry_accepts_confirmed_supervisor_heartbeat_stale(self):
        plan = replace(
            plan_for(self.now, max_source_corrected_retries=1),
            transfers=TransferManifest((
                ManifestFile("bootstrap.py", "1" * 64, 12, TransferDirection.UPLOAD),
                ManifestFile("result.json", "2" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        for number in (1, 2):
            attempt, _ = self.reserve(number, plan=plan)
            self.store.cancel_uncreated(attempt.attempt_id)
        attempt, _ = self.reserve(3, plan=plan)
        self.claim_after_preflight(attempt.attempt_id)
        self.store.bind_pod(attempt.attempt_id, "pod-3", pod_name(3))
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.STARTED)
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.SUCCEEDED)
        self.store.append_stage_event(attempt.attempt_id, "workload", StageStatus.STARTED)
        self.store.append_stage_event(
            attempt.attempt_id, "workload", StageStatus.FAILED,
            failure_category=FailureCategory.RECONCILIATION_REQUIRED,
            error_code="supervisor_heartbeat_stale")
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.STARTED)
        self.store.request_stop(attempt.attempt_id)
        self.store.confirm_termination(attempt.attempt_id, "pod-3", ONE)
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.SUCCEEDED)

        corrected = replace(
            plan, source_commit="e" * 40, source_sha256="f" * 64,
            transfers=TransferManifest((
                ManifestFile("bootstrap.py", "3" * 64, 18, TransferDirection.UPLOAD),
                ManifestFile("result.json", "4" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        self.store.record_source_corrected_failure(attempt.attempt_id, corrected, "9" * 64)
        retry = attempt_for(corrected, "attempt-4", 4, self.now)
        self.store.reserve_attempt(corrected, retry, pod_name(4))
        self.assertEqual(self.store.get_attempt("attempt-4")["state"], "reserved")
        self.assertTrue(self.store.verify_event_chain())

    def test_source_corrected_retry_accepts_cleaned_supervisor_stop(self):
        plan = plan_for(self.now, max_source_corrected_retries=1)
        for number in (1, 2):
            attempt, _ = self.reserve(number, plan=plan)
            self.store.cancel_uncreated(attempt.attempt_id)
        attempt, _ = self.reserve(3, plan=plan)
        self.claim_after_preflight(attempt.attempt_id)
        self.store.bind_pod(attempt.attempt_id, "pod-3", pod_name(3))
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.STARTED)
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.SUCCEEDED)
        self.store.append_stage_event(attempt.attempt_id, "workload", StageStatus.STARTED)
        self.store.append_stage_event(
            attempt.attempt_id, "workload", StageStatus.FAILED,
            failure_category=FailureCategory.RECONCILIATION_REQUIRED, error_code="supervisor_stopping")
        corrected = replace(plan, source_commit="e" * 40, source_sha256="f" * 64)
        with self.assertRaises(ExecutionError) as ineligible:
            self.store.record_source_corrected_failure(attempt.attempt_id, corrected, "9" * 64)
        self.assertEqual(ineligible.exception.code, "source_corrected_retry_workload_not_eligible")

        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.STARTED)
        self.store.request_stop(attempt.attempt_id)
        self.store.confirm_termination(attempt.attempt_id, "pod-3", ONE)
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.SUCCEEDED)
        self.store.record_source_corrected_failure(attempt.attempt_id, corrected, "9" * 64)
        retry = attempt_for(corrected, "attempt-4", 4, self.now)
        self.store.reserve_attempt(corrected, retry, pod_name(4))
        self.assertEqual(self.store.get_attempt("attempt-4")["state"], "reserved")
        self.assertTrue(self.store.verify_event_chain())

    def test_source_corrected_retry_rejects_other_supervisor_state_errors(self):
        plan = replace(
            plan_for(self.now, max_source_corrected_retries=1),
            transfers=TransferManifest((
                ManifestFile("bootstrap.py", "1" * 64, 12, TransferDirection.UPLOAD),
                ManifestFile("result.json", "2" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        for number in (1, 2):
            attempt, _ = self.reserve(number, plan=plan)
            self.store.cancel_uncreated(attempt.attempt_id)
        attempt, _ = self.reserve(3, plan=plan)
        self.claim_after_preflight(attempt.attempt_id)
        self.store.bind_pod(attempt.attempt_id, "pod-3", pod_name(3))
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.STARTED)
        self.store.append_stage_event(attempt.attempt_id, "upload", StageStatus.SUCCEEDED)
        self.store.append_stage_event(attempt.attempt_id, "workload", StageStatus.STARTED)
        self.store.append_stage_event(
            attempt.attempt_id, "workload", StageStatus.FAILED,
            failure_category=FailureCategory.RECONCILIATION_REQUIRED,
            error_code="supervisor_state_malformed")
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.STARTED)
        self.store.request_stop(attempt.attempt_id)
        self.store.confirm_termination(attempt.attempt_id, "pod-3", ONE)
        self.store.append_stage_event(attempt.attempt_id, "cleanup", StageStatus.SUCCEEDED)

        corrected = replace(
            plan, source_commit="e" * 40, source_sha256="f" * 64,
            transfers=TransferManifest((
                ManifestFile("bootstrap.py", "3" * 64, 18, TransferDirection.UPLOAD),
                ManifestFile("result.json", "4" * 64, 0, TransferDirection.DOWNLOAD),
            ), 1024, 4096))
        with self.assertRaises(ExecutionError) as ineligible:
            self.store.record_source_corrected_failure(
                attempt.attempt_id, corrected, "9" * 64)
        self.assertEqual(ineligible.exception.code,
                         "source_corrected_retry_workload_not_eligible")

    def test_extra_reservations_enforce_precreate_and_source_retry_classes_separately(self):
        code = "selected_region_not_available"
        plan = plan_for(
            self.now, max_precreate_retries=1,
            precreate_retryable_error_codes=(code,),
            max_source_corrected_retries=1)
        for number in (1, 2):
            attempt, _exposure = self.reserve(number, plan=plan)
            self.store.cancel_uncreated(attempt.attempt_id)
        attempt, _exposure = self.reserve(3, plan=plan)
        self.store.append_stage_event(
            attempt.attempt_id, "create", StageStatus.FAILED,
            failure_category=FailureCategory.RESOURCE_MISMATCH, error_code=code)
        self.store.record_precreate_failure(
            attempt.attempt_id, code, failure_category=FailureCategory.RESOURCE_MISMATCH,
            evidence_sha256="7" * 64, plan=plan)
        self.store.cancel_uncreated(attempt.attempt_id)

        fourth = attempt_for(plan, "attempt-4", 4, self.now)
        self.store.reserve_attempt(plan, fourth, pod_name(4))
        self.store.append_stage_event(
            "attempt-4", "create", StageStatus.FAILED,
            failure_category=FailureCategory.RESOURCE_MISMATCH, error_code=code)
        self.store.record_precreate_failure(
            "attempt-4", code, failure_category=FailureCategory.RESOURCE_MISMATCH,
            evidence_sha256="8" * 64, plan=plan)
        self.store.cancel_uncreated("attempt-4")

        fifth = attempt_for(plan, "attempt-5", 5, self.now)
        with self.assertRaises(ExecutionError) as exhausted:
            self.store.reserve_attempt(plan, fifth, pod_name(5))
        self.assertEqual(exhausted.exception.code, "precreate_retry_limit_exceeded")

    def activate_and_terminate(self, attempt, number=1):
        self.claim_after_preflight(attempt.attempt_id)
        self.store.bind_pod(attempt.attempt_id, f"pod-{number}", pod_name(number))
        self.store.request_stop(attempt.attempt_id)
        self.store.confirm_termination(attempt.attempt_id, f"pod-{number}", ONE)

    def test_completed_upload_staging_is_reclaimed_only_with_verified_replacement(self):
        content = b"synthetic upload"
        manifest = TransferManifest((ManifestFile("data/fixture.bin", sha256_bytes(content),
            len(content), TransferDirection.UPLOAD),), 1024, 4096)
        attempt, _ = self.reserve(plan=replace(self.plan, transfers=manifest))
        attempt_dir = self.root / "attempts" / attempt.attempt_id
        staged = attempt_dir / "upload" / "data" / "fixture.bin"
        staged.parent.mkdir(parents=True)
        staged.write_bytes(content)
        evidence = attempt_dir / "result.json"
        evidence.write_text("{}", encoding="utf-8")
        archive = self.root / "retained.zip"
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.writestr("data/fixture.bin", content)
        def reclaim():
            return reclaim_upload_staging(self.store, attempt.attempt_id,
                attempts_root=attempt_dir.parent, retained_archive=archive)
        with self.assertRaisesRegex(ValueError, "not confirmed terminal"):
            reclaim()
        self.assertTrue(staged.is_file())
        self.activate_and_terminate(attempt)
        self.assertEqual(self.store.transfer_manifest_for_attempt(attempt.attempt_id), manifest)
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.writestr("data/fixture.bin", b"wrong")
        with self.assertRaises(ValueError):
            reclaim()
        self.assertTrue(staged.is_file())
        with zipfile.ZipFile(archive, "w") as bundle:
            bundle.writestr("data/fixture.bin", content)
        extra = staged.parent / "unexpected.txt"
        extra.write_text("preserve", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "unexpected entry"):
            reclaim()
        self.assertTrue(staged.is_file())
        self.assertTrue(extra.is_file())
        extra.unlink()
        with patch.object(Path, "unlink", side_effect=OSError("interrupted")):
            with self.assertRaises(OSError):
                reclaim()
        self.assertTrue(staged.is_file())
        receipt = reclaim()
        self.assertEqual(receipt["status"], "reclaimed")
        self.assertEqual(receipt["reclaimable_bytes"], len(content))
        self.assertFalse((attempt_dir / "upload").exists())
        self.assertEqual(reclaim(), receipt)
        self.assertTrue(archive.is_file())
        self.assertTrue(evidence.is_file())

    def test_provider_factory_is_policy_bound_and_receives_exact_attempt_context(self):
        calls = []

        class Client:
            def pods(self): return []
            def pod(self, _pod_id): return {}
            def ssh_key_fingerprints(self): return frozenset()
            def _create_pod(self, _request): return {}
            def _delete_pod(self, _pod_id): return {}

        module = ModuleType("synthetic_provider_factory")

        def build(*, store, attempt_id, purpose):
            calls.append((store, attempt_id, purpose))
            return Client()

        module.build = build
        project = replace(self.plan.project,
                          provider_factory="synthetic_provider_factory:build")
        approval = replace(
            self.plan.approval,
            project_policy_sha256=sha256_bytes(encode_document("project_policy", project)))
        plan = replace(self.plan, project=project, approval=approval)
        attempt = attempt_for(plan, "attempt-factory-bound", 1, self.now)
        self.store.reserve_attempt(plan, attempt, pod_name(1))

        with patch.dict(sys.modules, {module.__name__: module}):
            client = provider_client_for_attempt(
                self.store, attempt.attempt_id, "controller")

        self.assertIsInstance(client, Client)
        self.assertEqual(calls, [(self.store, attempt.attempt_id, "controller")])

    def test_legacy_v3_project_policy_keeps_its_approved_hash_and_default_client(self):
        current = json.loads(encode_document("project_policy", self.plan.project))["payload"]
        legacy = dict(current)
        legacy.pop("provider_factory")
        legacy.pop("provider_factory_module_roots")
        policy = _project_policy_from_payload(legacy)
        legacy_document = canonical_json_bytes({
            "kind": "project_policy", "payload": legacy,
            "schema_version": self.plan.project.schema_version,
        })

        self.assertEqual(policy.provider_factory,
                         "runpod_experiments.provider_factory:default_provider_factory")
        self.assertEqual(_project_policy_digest(legacy, policy),
                         sha256_bytes(legacy_document))
        self.assertEqual(_project_policy_digest(current, self.plan.project),
                         sha256_bytes(encode_document("project_policy", self.plan.project)))

        intermediate = dict(current)
        intermediate.pop("provider_factory_module_roots")
        intermediate_document = canonical_json_bytes({
            "kind": "project_policy", "payload": intermediate,
            "schema_version": self.plan.project.schema_version,
        })
        self.assertEqual(
            _project_policy_digest(intermediate, _project_policy_from_payload(intermediate)),
            sha256_bytes(intermediate_document))

    def test_legacy_v3_plan_matches_without_weakening_factory_binding(self):
        envelope = json.loads(encode_document("execution_plan", self.plan))
        del envelope["payload"]["project"]["provider_factory"]
        del envelope["payload"]["project"]["provider_factory_module_roots"]
        legacy_document = canonical_json_bytes(envelope)

        self.assertTrue(_execution_plan_matches_document(legacy_document, self.plan))
        custom_project = replace(
            self.plan.project, provider_factory="consumer.adapter:build_client")
        custom_approval = replace(
            self.plan.approval,
            project_policy_sha256=sha256_bytes(
                encode_document("project_policy", custom_project)))
        self.assertFalse(_execution_plan_matches_document(
            legacy_document, replace(self.plan, project=custom_project,
                                     approval=custom_approval)))

    def test_provider_factory_imports_from_approved_module_root(self):
        factory_root = self.root / "provider-factory"
        factory_root.mkdir()
        module_name = "isolated_factory_" + uuid.uuid4().hex
        (factory_root / f"{module_name}.py").write_text('''
class Client:
    def pods(self): return []
    def pod(self, _pod_id): return {}
    def ssh_key_fingerprints(self): return frozenset()
    def _create_pod(self, _request): return {}
    def _delete_pod(self, _pod_id): return {}

def build_client(*, store, attempt_id, purpose):
    return Client()
''', encoding="utf-8")
        self.addCleanup(sys.modules.pop, module_name, None)
        self.addCleanup(lambda: sys.path.remove(str(factory_root))
                        if str(factory_root) in sys.path else None)
        project = replace(
            self.plan.project, provider_factory=f"{module_name}:build_client",
            provider_factory_module_roots=(str(factory_root),))
        approval = replace(
            self.plan.approval,
            project_policy_sha256=sha256_bytes(encode_document("project_policy", project)))
        plan = replace(self.plan, project=project, approval=approval)
        attempt = attempt_for(plan, "attempt-import-root", 1, self.now)
        self.store.reserve_attempt(plan, attempt, pod_name(1))

        client = provider_client_for_attempt(self.store, attempt.attempt_id, "controller")

        self.assertEqual(type(client).__name__, "Client")
        shared_root = str(Path(__import__("runpod_experiments").__file__).resolve().parent.parent)
        self.assertLess(sys.path.index(shared_root),
                        sys.path.index(str(factory_root)))

    def test_attempt_exposes_approved_policy_digest_without_reencoding(self):
        attempt, _ = self.reserve()
        self.assertEqual(
            self.store.project_policy_sha256_for_attempt(attempt.attempt_id),
            attempt.policy_sha256)

    def test_provider_factory_identifier_is_in_project_policy_hash(self):
        default_hash = sha256_bytes(encode_document("project_policy", self.plan.project))
        selected = replace(self.plan.project,
                           provider_factory="consumer.runpod_adapter:build_client")
        selected_hash = sha256_bytes(encode_document("project_policy", selected))
        self.assertNotEqual(default_hash, selected_hash)
        with self.assertRaises(ContractError):
            replace(self.plan.project, provider_factory="consumer; delete-all:client")

    def test_guarded_project_api_allows_only_claimed_create_and_stopping_exact_delete(self):
        class Scope:
            project_id = self.plan.project.project_id
            max_active_pods = 1

            def owns_name(_self, name):
                return name.startswith("nebula-")

            def owns(_self, pod):
                return isinstance(pod, dict) and _self.owns_name(pod.get("name"))

        class ProjectApi:
            def __init__(_self):
                _self.scope = Scope()
                _self.run_guard = None
                _self.created = []
                _self.deleted = []

            def call(_self, method, path, body=None):
                if method == "GET" and path == "/pods/pod-guarded-1":
                    return {"id": "pod-guarded-1", "name": "nebula-run-1",
                            "status": "RUNNING"}
                if method == "GET" and path.startswith("/pods"):
                    return {"pods": [], "pagination": {"hasNextPage": False}}
                if method == "POST" and path == "/pods":
                    _self.run_guard.authorize_create(_self.scope, body, [])
                    response = {"id": "pod-guarded-1", "name": body["name"]}
                    _self.created.append(dict(body))
                    _self.run_guard.created(response)
                    return response
                if method == "DELETE" and path == "/pods/pod-guarded-1":
                    pod = _self.call("GET", path)
                    if not _self.scope.owns(pod) or pod.get("id") != "pod-guarded-1":
                        raise AssertionError("fake project API ownership guard failed")
                    _self.run_guard.authorize_mutation(method, pod)
                    _self.deleted.append(path.rsplit("/", 1)[-1])
                    return {"id": "pod-guarded-1"}
                raise AssertionError(f"unexpected guarded API request: {method} {path}")

        attempt, _exposure = self.reserve()
        api = ProjectApi()
        client = GuardedProjectApiClient(api, self.store, attempt.attempt_id)
        request = self.store.create_request_for_attempt(attempt.attempt_id)
        with self.assertRaises(ExecutionError) as rejected:
            client._create_pod(request)
        self.assertIs(rejected.exception.category, FailureCategory.AUTHORIZATION)
        self.assertEqual(api.created, [])

        self.claim_after_preflight(attempt.attempt_id)
        response = client._create_pod(request)
        self.assertEqual(api.created, [request])
        self.store.bind_pod(attempt.attempt_id, response["id"], response["name"])
        with self.assertRaises(ExecutionError) as rejected:
            client._delete_pod(response["id"])
        self.assertIs(rejected.exception.category, FailureCategory.AUTHORIZATION)
        self.assertEqual(api.deleted, [])

        self.store.request_stop(attempt.attempt_id)
        client._delete_pod(response["id"])
        self.assertEqual(api.deleted, [response["id"]])

    def test_guarded_api_preserves_shared_authorization_errors(self):
        expected = ExecutionError(FailureCategory.AUTHORIZATION,
                                  "project_api_mutation_outside_attempt")

        class RejectingApi:
            run_guard = None

            def call(self, *_args, **_kwargs):
                raise expected

        client = GuardedProjectApiClient(RejectingApi(), self.store, "unused-attempt")
        with self.assertRaises(ExecutionError) as caught:
            client._request("DELETE", "/pods/foreign")
        self.assertIs(caught.exception, expected)

    def test_wal_initialization_retries_only_transient_database_lock(self):
        class FlakyWalConnection:
            def __init__(self):
                self.statements = []
                self.wal_attempts = 0

            def execute(self, statement):
                self.statements.append(statement)
                if statement == "PRAGMA journal_mode=WAL":
                    self.wal_attempts += 1
                    if self.wal_attempts < 3:
                        raise sqlite3.OperationalError("database is locked")
                return self

        connection = FlakyWalConnection()
        with patch("runpod_experiments.execution_store.time.sleep") as sleep:
            self.store._enable_wal(connection)
        self.assertEqual(connection.wal_attempts, 3)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(connection.statements[0], "PRAGMA busy_timeout = 0")
        self.assertEqual(connection.statements[-1], "PRAGMA busy_timeout = 15000")

        class InvalidWalConnection:
            def __init__(self):
                self.statements = []

            def execute(self, statement):
                self.statements.append(statement)
                if statement == "PRAGMA journal_mode=WAL":
                    raise sqlite3.OperationalError("disk I/O error")
                return self

        invalid = InvalidWalConnection()
        with patch("runpod_experiments.execution_store.time.sleep") as sleep:
            with self.assertRaisesRegex(sqlite3.OperationalError, "disk I/O error"):
                self.store._enable_wal(invalid)
        self.assertEqual(invalid.statements.count("PRAGMA journal_mode=WAL"), 1)
        self.assertEqual(invalid.statements[-1], "PRAGMA busy_timeout = 15000")
        sleep.assert_not_called()

    def test_wal_retry_honors_deadline_and_extended_sqlite_busy_codes(self):
        class BusyWalConnection:
            def __init__(self):
                self.attempts = 0

            def execute(self, statement):
                if statement == "PRAGMA journal_mode=WAL":
                    self.attempts += 1
                    error = sqlite3.OperationalError("database is locked")
                    error.sqlite_errorcode = sqlite3.SQLITE_BUSY_SNAPSHOT
                    raise error
                return self

        connection = BusyWalConnection()
        original_timeout = self.store._timeout_seconds
        self.store._timeout_seconds = 1
        self.addCleanup(setattr, self.store, "_timeout_seconds", original_timeout)
        with patch("runpod_experiments.execution_store.time.monotonic",
                   side_effect=(10.0, 10.25, 11.01)), \
                patch("runpod_experiments.execution_store.time.sleep") as sleep:
            with self.assertRaisesRegex(sqlite3.OperationalError, "database is locked"):
                self.store._enable_wal(connection)
        self.assertEqual(connection.attempts, 2)
        sleep.assert_called_once_with(0.05)

    def test_reservation_is_transactional_persistent_and_hash_chained(self):
        attempt, exposure = self.reserve()
        self.assertEqual(exposure, 105_000)
        snapshot = self.store.accounting_snapshot(self.plan.project.project_id,
                                                  self.plan.approval.approval_id)
        self.assertEqual(snapshot.reserved_micro_usd, exposure)
        self.assertEqual(snapshot.active_resources, 1)
        self.assertEqual(snapshot.active_hourly_micro_usd, 300_000)
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["state"], "reserved")
        self.assertEqual(self.store.reserve_attempt(self.plan, attempt, pod_name(1)), exposure)
        self.assertEqual([event["event_type"] for event in self.store.events()], ["reserved"])

        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        self.assertEqual(reopened.get_attempt(attempt.attempt_id)["attempt_sha256"],
                         self.store.get_attempt(attempt.attempt_id)["attempt_sha256"])
        self.assertTrue(reopened.verify_event_chain())
        self.assertEqual([event["event_type"] for event in reopened.events()], ["reserved"])

    def test_stage_events_are_typed_durable_and_do_not_change_lifecycle_projection(self):
        attempt, _ = self.reserve()
        self.assertTrue(self.store.verify_execution_plan(attempt.attempt_id, self.plan))
        started = self.store.append_stage_event(
            attempt.attempt_id, "upload", StageStatus.STARTED)
        completed = self.store.append_stage_event(
            attempt.attempt_id, "upload", StageStatus.SUCCEEDED,
            evidence_sha256=(ONE,))
        failed = self.store.append_stage_event(
            attempt.attempt_id, "launch", StageStatus.FAILED,
            failure_category=FailureCategory.SETUP_FAILURE,
            error_code="launch_config_invalid")
        self.assertEqual((started.sequence, completed.sequence, failed.sequence), (1, 2, 3))
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        self.assertTrue(self.store.verify_event_chain())

        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        restored = reopened.get_stage_events(attempt.attempt_id)
        self.assertEqual([event.stage for event in restored], ["upload", "upload", "launch"])
        self.assertEqual(restored[2].failure_category, FailureCategory.SETUP_FAILURE)
        self.assertEqual(restored[2].error_code, "launch_config_invalid")
        with self.assertRaises(ContractError):
            self.store.append_stage_event(
                attempt.attempt_id, "bad-stage", StageStatus.FAILED)

    def test_create_claim_and_lifecycle_transitions_preserve_identity(self):
        attempt, _ = self.reserve()
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        self.claim_after_preflight(attempt.attempt_id)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        claimed = reopened.get_attempt(attempt.attempt_id)
        self.assertEqual(claimed["state"], "create_claimed")
        self.assertEqual(claimed["create_claimed_epoch"], self.now)
        with self.assertRaises(ExecutionError):
            reopened.claim_create(attempt.attempt_id)
        with self.assertRaises(ExecutionError):
            self.store.claim_create(attempt.attempt_id)
        self.store.require_reconciliation(attempt.attempt_id, "create_timeout")
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        prior_event_count = len(self.store.events())
        self.store.require_reconciliation(attempt.attempt_id, "create_timeout")
        self.assertEqual(len(self.store.events()), prior_event_count)
        with self.assertRaises(ExecutionError):
            self.store.bind_pod(attempt.attempt_id, "pod-1", pod_name(2))
        self.store.bind_pod(attempt.attempt_id, "pod-1", pod_name(1))
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["state"], "active")
        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        self.assertEqual(reopened.get_attempt(attempt.attempt_id)["pod_id"], "pod-1")
        with self.assertRaises(ExecutionError):
            self.store.confirm_termination(attempt.attempt_id, "pod-2", ONE)
        self.store.request_stop(attempt.attempt_id)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        prior_event_count = len(self.store.events())
        self.store.request_stop(attempt.attempt_id)
        self.assertEqual(len(self.store.events()), prior_event_count)
        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        self.assertEqual(reopened.get_attempt(attempt.attempt_id)["state"], "stopping")
        self.store.confirm_termination(attempt.attempt_id, "pod-1", ONE)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        prior_event_count = len(self.store.events())
        self.store.confirm_termination(attempt.attempt_id, "pod-1", ONE)
        self.assertEqual(len(self.store.events()), prior_event_count)
        record = self.store.get_attempt(attempt.attempt_id)
        self.assertEqual(record["state"], "terminated")
        self.assertEqual(record["exposure_micro_usd"], 105_000)
        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        self.assertEqual(reopened.get_attempt(attempt.attempt_id)["state"], "terminated")
        self.assertEqual(reopened.get_attempt(attempt.attempt_id)["terminated_epoch"], self.now)
        self.assertTrue(self.store.verify_event_chain())

    def test_nonexpiring_approval_persists_and_can_authorize_later_bounded_attempt(self):
        scope = replace(self.plan.approval, expires_epoch=None)
        plan = replace(self.plan, approval=scope)
        first = attempt_for(plan, "attempt-1", 1, self.now)
        self.store.reserve_attempt(plan, first, pod_name(1))
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute(
                "SELECT expires_epoch FROM execution_approvals WHERE approval_id=?",
                (scope.approval_id,)).fetchone()
        self.assertEqual(row[0], NO_APPROVAL_EXPIRY_SQL_EPOCH)
        self.activate_and_terminate(first, 1)

        self.now += 10 * 365 * 24 * 60 * 60
        second = attempt_for(plan, "attempt-2", 2, self.now)
        self.store.reserve_attempt(plan, second, pod_name(2))
        self.assertEqual(self.store.get_attempt(second.attempt_id)["state"], "reserved")

    def test_create_request_reconstructs_from_immutable_documents_after_reopen(self):
        attempt, _ = self.reserve()
        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        request = reopened.create_request_for_attempt(attempt.attempt_id)
        self.assertEqual(request["name"], pod_name(1))
        self.assertEqual(request["image"], self.plan.provisioning.image_ref)
        self.assertEqual(request["dataCenterIds"], ["EU-TEST-1"])
        self.assertEqual(request["cpu"], {"id": "cpu-small", "vcpuCount": 4})
        self.assertEqual(reopened.selected_quote_for_attempt(attempt.attempt_id),
                         attempt.selected_quote)

    def test_create_claim_requires_a_fresh_hash_bound_preflight(self):
        attempt, _ = self.reserve()
        with self.assertRaises(ExecutionError) as caught:
            self.store.claim_create(attempt.attempt_id)
        self.assertEqual(caught.exception.code, "create_preflight_missing")
        prepare_test_preflight(self.store, attempt.attempt_id)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        preflight = self.store.events()[-1]["payload"]
        self.assertNotIn("fixture-key", repr(preflight))
        self.store.claim_create(attempt.attempt_id)

    def test_create_claim_rejects_a_stale_preflight_without_consuming_claim(self):
        attempt, _ = self.reserve()
        prepare_test_preflight(self.store, attempt.attempt_id)
        self.now += 61
        with self.assertRaises(ExecutionError) as caught:
            self.store.claim_create(attempt.attempt_id)
        self.assertEqual(caught.exception.code, "create_preflight_stale")
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["state"], "reserved")

    def test_reservation_rejects_a_create_request_digest_mismatch(self):
        attempt = attempt_for(self.plan, "attempt-mismatch", 1, self.now)
        with self.assertRaises(ExecutionError) as caught:
            self.store.reserve_attempt(self.plan, replace(attempt, request_sha256="f" * 64),
                                      pod_name(1))
        self.assertEqual(caught.exception.code, "create_request_digest_mismatch")
        self.assertEqual(self.store.events(), ())

    def test_attempt_integrity_rejects_mutated_pod_identity_projection(self):
        attempt, _ = self.reserve()
        self.activate_and_terminate(attempt)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("UPDATE execution_attempts SET pod_id=? WHERE attempt_id=?",
                       ("pod-forged", attempt.attempt_id))
            db.commit()
        with self.assertRaises(ExecutionError) as caught:
            self.store.verify_attempt_lifecycle_projection(attempt.attempt_id)
        self.assertEqual(caught.exception.code, "attempt_projection_mismatch")
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("UPDATE execution_attempts SET pod_id=?,state=? WHERE attempt_id=?",
                       ("pod-1", "active", attempt.attempt_id))
            db.commit()
        with self.assertRaises(ExecutionError) as caught:
            self.store.verify_attempt_lifecycle_projection(attempt.attempt_id)
        self.assertEqual(caught.exception.code, "attempt_projection_mismatch")

    def test_store_backed_delete_requires_stopping_state_and_exact_live_identity(self):
        attempt, _ = self.reserve()
        self.assertEqual(self.store.project_policy_for_attempt(attempt.attempt_id),
                         self.plan.project)
        self.claim_after_preflight(attempt.attempt_id)
        self.store.bind_pod(attempt.attempt_id, "pod-1", pod_name(1))

        class Provider:
            def __init__(self):
                self.detail = {"id": "pod-1", "name": "nebula-other", "status": "RUNNING"}
                self.delete_calls = []
                self.delete_error = None

            def pod(self, pod_id):
                if self.detail["id"] != pod_id:
                    raise ProviderError("missing", status=404)
                return dict(self.detail)

            def _delete_pod(self, pod_id):
                self.delete_calls.append(pod_id)
                if self.delete_error is not None:
                    raise self.delete_error

        provider = Provider()
        with self.assertRaises(ExecutionError) as caught:
            request_delete_for_store_attempt(
                provider, self.store, attempt.attempt_id,
                self.plan.project.project_id)
        self.assertEqual(caught.exception.code, "attempt_not_stoppable")
        self.store.request_stop(attempt.attempt_id)
        with self.assertRaises(ExecutionError) as caught:
            request_delete_for_store_attempt(
                provider, self.store, attempt.attempt_id,
                self.plan.project.project_id)
        self.assertEqual(caught.exception.code, "attempt_identity_mismatch")
        self.assertEqual(provider.delete_calls, [])

        provider.detail["name"] = pod_name(1)
        self.assertEqual(request_delete_for_store_attempt(
            provider, self.store, attempt.attempt_id,
            self.plan.project.project_id), "delete_requested")
        self.assertEqual(provider.delete_calls, ["pod-1"])
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["state"], "stopping")

        provider.detail["status"] = "TERMINATED"
        self.assertEqual(request_delete_for_store_attempt(
            provider, self.store, attempt.attempt_id,
            self.plan.project.project_id), "already_terminated")
        self.assertEqual(provider.delete_calls, ["pod-1"])

        provider.detail["status"] = "RUNNING"
        provider.delete_error = ProviderError("private provider text", status=503)
        with self.assertRaises(ExecutionError) as caught:
            request_delete_for_store_attempt(
                provider, self.store, attempt.attempt_id,
                self.plan.project.project_id)
        self.assertEqual(caught.exception.code, "http_503")
        self.assertEqual(caught.exception.category, FailureCategory.AMBIGUOUS_OPERATION)

    def test_store_cleanup_monitor_reconciles_exact_create_and_confirms_cleanup(self):
        class Provider:
            def __init__(self):
                self.inventory = []
                self.details = {}
                self.delete_calls = []
                self.inventory_calls = 0

            def pods(self):
                self.inventory_calls += 1
                return [dict(item) for item in self.inventory]

            def pod(self, pod_id):
                if pod_id not in self.details:
                    raise ProviderError("missing", status=404)
                return dict(self.details[pod_id])

            def _delete_pod(self, pod_id):
                self.delete_calls.append(pod_id)

        attempt, _ = self.reserve()
        self.claim_after_preflight(attempt.attempt_id)
        provider = Provider()
        live = {
            "id": "pod-1", "name": pod_name(1), "status": "RUNNING", "cost": 0.3,
            "cloud": "SECURE", "image": "runpod/base@" + self.plan.resource_options[0].image_digest,
            "disk": 20, "dataCenterId": "EU-TEST-1",
            "cpu": {"id": "cpu-small", "vcpuCount": 4, "memory": 8}, "mounts": {},
        }
        provider.inventory = [dict(live)]
        provider.details["pod-1"] = dict(live)
        monitor = StoreCleanupMonitor(
            provider, self.store, attempt.attempt_id,
            self.plan.project.project_id, clock=lambda: self.now)

        self.assertEqual(monitor.observe(), "active")
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["pod_id"], "pod-1")
        # A bound live attempt uses its exact, scope-checked Pod detail on
        # routine polls; full inventory remains for create/absence reconciliation.
        self.assertEqual(monitor.observe(), "active")
        self.assertEqual(provider.inventory_calls, 1)
        self.assertEqual(monitor.observe(stop=True), "delete_requested")
        self.assertEqual(provider.inventory_calls, 1)
        self.assertEqual(provider.delete_calls, ["pod-1"])
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["state"], "stopping")

        provider.inventory = []
        provider.details["pod-1"]["status"] = "TERMINATED"
        self.assertEqual(monitor.observe(), "confirming_absence")
        self.assertEqual(monitor.observe(), "confirming_absence")
        self.assertEqual(monitor.observe(), "terminated")
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["state"], "terminated")
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))

    def test_store_cleanup_monitor_deletes_exact_pod_when_resource_profile_is_violated(self):
        class Provider:
            def __init__(self, pod):
                self.pod_record = dict(pod)
                self.delete_calls = []

            def pods(self):
                return [dict(self.pod_record)]

            def pod(self, _pod_id):
                return dict(self.pod_record)

            def _delete_pod(self, pod_id):
                self.delete_calls.append(pod_id)

        attempt, _ = self.reserve()
        self.claim_after_preflight(attempt.attempt_id)
        live = {
            "id": "pod-1", "name": pod_name(1), "status": "RUNNING", "cost": 0.3,
            "cloud": "SECURE", "image": "runpod/base@" + self.plan.resource_options[0].image_digest,
            "disk": 20, "dataCenterId": "EU-TEST-1",
            "cpu": {"id": "cpu-other", "vcpuCount": 4, "memory": 8}, "mounts": {},
        }
        provider = Provider(live)
        monitor = StoreCleanupMonitor(
            provider, self.store, attempt.attempt_id,
            self.plan.project.project_id, clock=lambda: self.now)

        self.assertEqual(monitor.observe(), "delete_requested")
        self.assertEqual(monitor.stop_reason, "unexpected_resource_shape")
        self.assertEqual(provider.delete_calls, ["pod-1"])
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["state"], "stopping")

    def test_selected_resource_is_reconstructed_from_hash_bound_attempt_plan(self):
        attempt, _ = self.reserve()
        profile, region = self.store.selected_resource_for_attempt(attempt.attempt_id)
        self.assertEqual(profile, self.plan.resource_options[0])
        self.assertEqual(region, "EU-TEST-1")
        pod = {
            "status": "RUNNING", "cost": 0.3, "cloud": "SECURE",
            "image": "runpod/base@" + profile.image_digest, "disk": profile.disk_gb,
            "dataCenterId": region, "cpu": {"id": profile.resource_id,
                "vcpuCount": profile.cpu_count, "memory": profile.memory_gb}, "mounts": {},
        }
        self.assertIsNone(resource_profile_violation(pod, profile, region))
        pod["cost"] = 0.300001
        self.assertEqual(resource_profile_violation(pod, profile, region),
                         "invalid_or_excess_hourly_rate")

    def test_resource_profile_guard_checks_gpu_system_memory_and_identity(self):
        profile = ResourceProfile(
            ResourceKind.GPU, "NVIDIA A40", 600_000, ("EU-TEST-1",),
            "sha256:" + ZERO, 30, 8, 32, 1, 48, "12.4")
        pod = {
            "status": "RUNNING", "cost": 0.59, "cloud": "SECURE",
            "image": "runpod/gpu@" + profile.image_digest, "disk": 30,
            "dataCenterId": "EU-TEST-1", "cudaVersion": "12.8",
            "gpu": {"id": "NVIDIA A40", "count": 1, "vcpuCount": 8, "memory": 48},
            "mounts": {},
        }
        self.assertEqual(resource_profile_violation(pod, profile, "EU-TEST-1"),
                         "unverifiable_gpu_profile")
        pod["gpu"]["memory"] = 30
        self.assertEqual(resource_profile_violation(pod, profile, "EU-TEST-1"),
                         "unexpected_resource_shape")
        pod["gpu"]["memory"] = 48
        pod["cudaVersion"] = "12.3"
        self.assertEqual(resource_profile_violation(pod, profile, "EU-TEST-1"),
                         "unexpected_resource_shape")

    def test_gpu_create_request_uses_per_gpu_system_requirements(self):
        from runpod_experiments.create_spec import build_pod_create_request

        profile = ResourceProfile(
            ResourceKind.GPU, "NVIDIA A40", 600_000, ("EU-TEST-1",),
            "sha256:" + ZERO, 30, 8, 64, 2, 48, "12.4")
        provisioning = PodProvisioningSpec("runpod/gpu@sha256:" + ZERO, ("22/tcp",))
        request = build_pod_create_request(provisioning, profile, "EU-TEST-1", "nebula-gpu-1")
        self.assertEqual(request["gpu"], {
            "id": "NVIDIA A40", "count": 2, "minRamPerGpu": 32,
            "minVcpuCountPerGpu": 4, "minCudaVersion": "12.4",
        })

    def test_store_cleanup_monitor_keeps_ambiguous_create_held_until_three_absences(self):
        class Provider:
            def pods(self):
                return []

            def pod(self, pod_id):
                raise ProviderError("missing", status=404)

            def _delete_pod(self, pod_id):
                raise AssertionError("an unbound create must never be deleted")

        attempt, exposure = self.reserve()
        self.claim_after_preflight(attempt.attempt_id)
        monitor = StoreCleanupMonitor(
            Provider(), self.store, attempt.attempt_id,
            self.plan.project.project_id, clock=lambda: self.now)

        self.assertEqual(monitor.observe(), "unresolved")
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["exposure_micro_usd"], exposure)
        self.assertEqual(monitor.observe(stop=True), "confirming_absence")
        self.assertEqual(monitor.observe(), "confirming_absence")
        self.assertEqual(monitor.observe(), "not_created")
        record = self.store.get_attempt(attempt.attempt_id)
        self.assertEqual(record["state"], "cancelled")
        self.assertEqual(record["exposure_micro_usd"], 0)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))

    def test_store_cleanup_monitor_uses_independent_supervisor_loop(self):
        class Provider:
            def pods(self):
                return []

            def pod(self, pod_id):
                raise ProviderError("missing", status=404)

            def _delete_pod(self, pod_id):
                raise AssertionError("no Pod is bound")

        attempt, _ = self.reserve()
        monitor = StoreCleanupMonitor(
            Provider(), self.store, attempt.attempt_id,
            self.plan.project.project_id, clock=lambda: self.now)
        state = run_supervisor(
            monitor, self.root / "store-supervisor", self.now + 100,
            interval=1, clock=lambda: self.now, monotonic=lambda: 0,
            sleep=lambda _: None, max_polls=1)
        self.assertTrue(state["ready"])
        self.assertEqual(state["outcome"], "reserved")
        self.assertEqual(state["policy_sha256"], monitor.policy_sha256)
        self.assertEqual(state["attempt_sha256"],
                         self.store.get_attempt(attempt.attempt_id)["attempt_sha256"])

    def test_store_launcher_passes_only_state_identity_and_persisted_deadline(self):
        config = StateStoreConfig(self.root / "store-launch-state", "TEST-HOST")
        store = config.open_execution_store(self.plan.project.project_id, clock=lambda: self.now)
        attempt = attempt_for(self.plan, "attempt-launch", 1, self.now)
        store.reserve_attempt(self.plan, attempt, pod_name(1))
        captured = {}

        def popen(argv, **kwargs):
            captured.update(argv=argv, kwargs=kwargs)
            return "child-process"

        result = launch_execution_store(
            config, attempt.attempt_id, self.plan.project.project_id,
            self.root / "store-launch-control", popen=popen)
        command = " ".join(captured["argv"])
        self.assertEqual(result, "child-process")
        self.assertIn(str(config.state_root), command)
        self.assertIn("--controller-host TEST-HOST", command)
        self.assertIn(f"--deadline {attempt.deadline_epoch}", command)
        self.assertNotIn("apikey", command.lower())
        self.assertTrue(captured["kwargs"]["close_fds"])

    def test_collector_launcher_passes_approved_factory_module_roots(self):
        factory_root = self.root / "collector-factory"
        factory_root.mkdir()
        module_name = "collector_factory_" + uuid.uuid4().hex
        marker = self.root / "collector-factory-used.json"
        (factory_root / f"{module_name}.py").write_text(f'''
import json
from pathlib import Path

class Client:
    def pod(self, pod_id):
        return {{"id": pod_id, "name": "nebula-run-1", "status": "RUNNING", "ssh": {{}}}}

def build_client(*, store, attempt_id, purpose):
    Path({str(marker)!r}).write_text(
        json.dumps({{"attempt_id": attempt_id, "purpose": purpose}}), encoding="utf-8")
    return Client()
''', encoding="utf-8")
        project = replace(
            self.plan.project,
            provider_factory=f"{module_name}:build_client",
            provider_factory_module_roots=(str(factory_root),))
        approval = replace(
            self.plan.approval,
            project_policy_sha256=sha256_bytes(encode_document("project_policy", project)))
        plan = replace(self.plan, project=project, approval=approval)
        config = StateStoreConfig(self.root / "collector-roots-state", "TEST-HOST")
        store = config.open_execution_store(plan.project.project_id, clock=lambda: self.now)
        attempt = attempt_for(plan, "attempt-collector-roots", 1, self.now)
        store.reserve_attempt(plan, attempt, pod_name(1))
        prepare_test_preflight(store, attempt.attempt_id)
        store.claim_create(attempt.attempt_id)
        store.bind_pod(attempt.attempt_id, "pod-collector-roots", pod_name(1))
        key_file = self.root / "collector-key"
        known_hosts = self.root / "collector-known-hosts"
        key_file.touch()
        known_hosts.touch()
        collector_directory = (config.state_root / plan.project.project_id /
                               attempt.attempt_id / "collector")
        collector_directory.mkdir(parents=True)
        (collector_directory / "collection.stop").touch()
        package_parent = Path(__file__).resolve().parents[1]
        with patch.dict(os.environ, {
                "PYTHONPATH": str(package_parent),
                "RUNPOD_EXPERIMENTS_TEST_MODE": "1"}):
            process = launch_collector(
                config, attempt.attempt_id, plan.project.project_id,
                self.root / "collector-artifacts", ["result.json"], key_file,
                known_hosts, "/work")
            process.wait(timeout=20)

        self.assertEqual(process.returncode, 0,
                         (collector_directory / "collection-process.log").read_text(
                             encoding="utf-8", errors="replace"))
        self.assertEqual(json.loads(marker.read_text(encoding="utf-8")), {
            "attempt_id": attempt.attempt_id, "purpose": "collector"})
        self.assertEqual(json.loads(process.args[3]), [str(factory_root)])

    def test_real_detached_store_supervisor_survives_launcher_parent_exit(self):
        self._check_detached_store_supervisor_after_parent_exit(False)

    def test_real_detached_store_supervisor_latches_controller_exit(self):
        self._check_detached_store_supervisor_after_parent_exit(True)

    def _check_detached_store_supervisor_after_parent_exit(self, stop_on_controller_exit):
        factory_module = self.root / "detached_fake_provider.py"
        factory_module.write_text('''
import json
import os
import time
from pathlib import Path
from runpod_experiments.runpod import ProviderError

class Client:
    def pods(self):
        gate = Path(os.environ["RUNPOD_TEST_RELEASE_FILE"])
        deadline = time.monotonic() + 20
        while not gate.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        if not gate.exists(): raise TimeoutError("test provider read was not released")
        return []
    def pod(self, pod_id): raise ProviderError("missing", 404)
    def cpu_offer(self, *_args, **_kwargs): return {}
    def gpu_offer(self, *_args, **_kwargs): return {}
    def pod_billing(self, *_args, **_kwargs): return {}
    def ssh_key_fingerprints(self): return frozenset()
    def _create_pod(self, _request): raise AssertionError("unexpected create")
    def _delete_pod(self, _pod_id): raise AssertionError("unexpected delete")

def build(*, store, attempt_id, purpose):
    Path(os.environ["RUNPOD_TEST_FACTORY_MARKER"]).write_text(
        json.dumps({"attempt_id": attempt_id, "purpose": purpose}), encoding="utf-8")
    return Client()
''', encoding="utf-8")
        project = replace(
            self.plan.project,
            provider_factory="detached_fake_provider:build",
            provider_factory_module_roots=(str(self.root),))
        approval = replace(
            self.plan.approval,
            project_policy_sha256=sha256_bytes(encode_document("project_policy", project)))
        plan = replace(self.plan, project=project, approval=approval)
        config = StateStoreConfig(self.root / "detached-state", "TEST-HOST")
        store = config.open_execution_store(plan.project.project_id, clock=lambda: self.now)
        attempt = attempt_for(plan, "attempt-parent-exit", 1, self.now)
        store.reserve_attempt(plan, attempt, pod_name(1))
        control = self.root / "detached-control"
        control.mkdir()
        if not stop_on_controller_exit:
            (control / "stop.request").touch()
        gate = self.root / "release-provider-read"
        factory_marker = self.root / "provider-factory-used.json"
        package_parent = Path(__import__("runpod_experiments").__file__).resolve().parent.parent
        source = '''
import os
import sys
import subprocess
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from runpod_experiments.state_config import StateStoreConfig
from runpod_experiments.supervisor_process import launch_execution_store
root = Path(sys.argv[2]); state_root = Path(sys.argv[3]); control = Path(sys.argv[4])
project, attempt = sys.argv[5], sys.argv[6]
os.environ["RUNPOD_TEST_RELEASE_FILE"] = sys.argv[7]
child = launch_execution_store(StateStoreConfig(state_root, "TEST-HOST"), attempt,
                               project, control, stop_on_controller_exit=sys.argv[8] == "True")
(root / "child.pid").write_text(str(child.pid), encoding="ascii")
if child.stdin is not None:
    child.stdin.close()
'''
        env = dict(os.environ)
        # The parent and child see only the shared package through the
        # environment. The detached supervisor must receive the approved
        # consumer module root from the stored project policy.
        env["PYTHONPATH"] = str(package_parent)
        env["RUNPOD_TEST_RELEASE_FILE"] = str(gate)
        env["RUNPOD_TEST_FACTORY_MARKER"] = str(factory_marker)
        env["RUNPOD_EXPERIMENTS_TEST_MODE"] = "1"
        process = subprocess.run(
            [sys.executable, "-c", source,
             str(package_parent), str(self.root),
             str(config.state_root), str(control), plan.project.project_id,
             attempt.attempt_id, str(gate), str(stop_on_controller_exit)],
            env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(process.returncode, 0, process.stderr)
        child_pid = int((self.root / "child.pid").read_text(encoding="ascii"))
        factory_deadline = time.monotonic() + 20
        while not factory_marker.exists() and time.monotonic() < factory_deadline:
            time.sleep(0.02)
        self.assertTrue(factory_marker.exists(), "supervisor did not load the policy-bound provider factory")
        self.assertEqual(json.loads(factory_marker.read_text(encoding="utf-8")), {
            "attempt_id": attempt.attempt_id, "purpose": "supervisor"})
        # The fake provider read is blocked until after the launcher parent exits.
        # The real supervisor PID must observe EOF on its controller pipe after
        # the parent exits, then cancel this still-uncreated attempt.
        gate.touch()
        state_path = control / "supervisor.json"
        deadline = time.monotonic() + 20
        state = None
        while not state_path.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        while state_path.exists() and time.monotonic() < deadline:
            try:
                candidate = json.loads(state_path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                time.sleep(0.02)
                continue
            if candidate.get("stopping") and candidate.get("not_created"):
                state = candidate
                break
            time.sleep(0.02)
        self.assertIsNotNone(state, (control / "supervisor-process.log").read_text(
            encoding="utf-8", errors="replace"))
        self.assertEqual(state["pid"], child_pid)
        self.assertTrue(state["ready"])
        self.assertTrue(state["not_created"])
        self.assertEqual(state["stop_reason"],
                         "controller_exited" if stop_on_controller_exit else "stop_file_requested")
        self.assertEqual(state["attempt_sha256"],
                         store.get_attempt(attempt.attempt_id)["attempt_sha256"])
        self.assertEqual(store.get_attempt(attempt.attempt_id)["state"], "cancelled")
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes
            kernel = ctypes.windll.kernel32
            kernel.OpenProcess.restype = wintypes.HANDLE
            kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
            kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
            kernel.CloseHandle.argtypes = [wintypes.HANDLE]
            handle = kernel.OpenProcess(0x00100000, False, child_pid)  # SYNCHRONIZE
            if handle:
                try:
                    self.assertEqual(kernel.WaitForSingleObject(handle, 10_000), 0)
                finally:
                    kernel.CloseHandle(handle)
            else:
                self.assertEqual(kernel.GetLastError(), 87)  # ERROR_INVALID_PARAMETER: already exited
        else:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                try:
                    os.kill(child_pid, 0)
                except ProcessLookupError:
                    break
                time.sleep(0.02)
            else:
                self.fail("detached supervisor did not exit after cancelling the reserved attempt")

    def test_cancel_releases_only_an_unclaimed_reservation(self):
        attempt, exposure = self.reserve()
        self.store.cancel_uncreated(attempt.attempt_id)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        prior_event_count = len(self.store.events())
        self.store.cancel_uncreated(attempt.attempt_id)
        self.assertEqual(len(self.store.events()), prior_event_count)
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["exposure_micro_usd"], 0)
        self.assertEqual(self.store.accounting_snapshot(
            self.plan.project.project_id, self.plan.approval.approval_id).reserved_micro_usd, 0)
        with self.assertRaises(ExecutionError):
            self.store.claim_create(attempt.attempt_id)
        self.assertGreater(exposure, 0)

    def test_ambiguous_create_absence_releases_hold_only_after_explicit_reconciliation(self):
        attempt, _ = self.reserve()
        self.claim_after_preflight(attempt.attempt_id)
        with self.assertRaises(ExecutionError):
            self.store.confirm_absence(attempt.attempt_id, ONE)
        self.store.require_reconciliation(attempt.attempt_id, "create_timeout")
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        self.store.confirm_absence(attempt.attempt_id, ONE)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(attempt.attempt_id))
        prior_event_count = len(self.store.events())
        self.store.confirm_absence(attempt.attempt_id, ONE)
        self.assertEqual(len(self.store.events()), prior_event_count)
        record = self.store.get_attempt(attempt.attempt_id)
        self.assertEqual(record["state"], "cancelled")
        self.assertEqual(record["exposure_micro_usd"], 0)
        self.assertEqual(record["billing_complete"], 1)

    def test_ambiguous_stop_can_reconcile_present_then_confirm_absence(self):
        another, exposure = self.reserve()
        self.claim_after_preflight(another.attempt_id)
        self.store.bind_pod(another.attempt_id, "pod-1", pod_name(1))
        self.store.request_stop(another.attempt_id)
        self.store.require_reconciliation(another.attempt_id, "delete_timeout")
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(another.attempt_id))
        self.store.bind_pod(another.attempt_id, "pod-1", pod_name(1))
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(another.attempt_id))
        self.assertEqual(self.store.get_attempt(another.attempt_id)["state"], "active")
        self.store.request_stop(another.attempt_id)
        self.store.require_reconciliation(another.attempt_id, "delete_timeout")
        self.store.confirm_absence(another.attempt_id, "2" * 64)
        self.assertTrue(self.store.verify_attempt_lifecycle_projection(another.attempt_id))
        record = self.store.get_attempt(another.attempt_id)
        self.assertEqual(record["state"], "terminated")
        self.assertEqual(record["exposure_micro_usd"], exposure)
        self.store.mark_billing_complete(another.attempt_id, "3" * 64,
                                         self.now - 1, self.now + 1800)

    def test_total_cap_and_project_slots_are_checked_before_admission(self):
        self.reserve()
        second = attempt_for(self.plan, "attempt-2", 2, self.now)
        with self.assertRaises(ExecutionError) as caught:
            self.store.reserve_attempt(self.plan, second, pod_name(2))
        self.assertEqual(caught.exception.code, "project_slots_exhausted")

        two_slots = plan_for(self.now, max_total=150_000, max_slots=2)
        second_store = ExecutionStore(str(self.root / "small-cap.sqlite"),
                                      project_id=two_slots.project.project_id,
                                      controller_host="TEST-HOST", clock=lambda: self.now)
        first = attempt_for(two_slots, "budget-one", 1, self.now)
        second = attempt_for(two_slots, "budget-two", 2, self.now)
        second_store.reserve_attempt(two_slots, first, pod_name(1))
        with self.assertRaises(ExecutionError) as caught:
            second_store.reserve_attempt(two_slots, second, pod_name(2))
        self.assertEqual(caught.exception.code, "total_cap_exceeded")

    def test_hourly_cap_is_checked_across_active_attempts_in_approval_scope(self):
        limited = plan_for(self.now, max_total=1_000_000, max_slots=2,
                           max_hourly=500_000)
        limited_store = ExecutionStore(str(self.root / "hourly-cap.sqlite"),
                                       project_id=limited.project.project_id,
                                       controller_host="TEST-HOST", clock=lambda: self.now)
        first = attempt_for(limited, "hourly-one", 1, self.now)
        second = attempt_for(limited, "hourly-two", 2, self.now)
        limited_store.reserve_attempt(limited, first, pod_name(1))
        with self.assertRaises(ExecutionError) as caught:
            limited_store.reserve_attempt(limited, second, pod_name(2))
        self.assertEqual(caught.exception.code, "hourly_cap_exceeded")

    def test_scope_reuse_cannot_change_caps_or_project_policy(self):
        self.reserve()
        changed_scope = plan_for(self.now, max_total=2_000_000)
        changed = attempt_for(changed_scope, "attempt-2", 2, self.now)
        with self.assertRaises(ExecutionError) as caught:
            self.store.reserve_attempt(changed_scope, changed, pod_name(2))
        self.assertEqual(caught.exception.code, "approval_scope_changed")

    def test_store_binds_canonical_project_and_controller_host_identity(self):
        attempt, _ = self.reserve()
        self.assertEqual(Path(self.store.path), self.path.resolve())
        for project_id, host_id in (("synthetic-other", "TEST-HOST"),
                                    (self.plan.project.project_id, "OTHER-HOST")):
            with self.subTest(project_id=project_id, host_id=host_id):
                with self.assertRaises(ExecutionError) as caught:
                    ExecutionStore(str(self.path), project_id=project_id,
                                   controller_host=host_id, clock=lambda: self.now)
                self.assertEqual(caught.exception.code, "store_identity_mismatch")
        with self.assertRaises(ExecutionError) as caught:
            self.store.accounting_snapshot("synthetic-other", self.plan.approval.approval_id)
        self.assertEqual(caught.exception.code, "store_identity_mismatch")
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["attempt_id"], attempt.attempt_id)

    def test_normalized_provider_billing_flows_into_transactional_accounting(self):
        attempt, exposure = self.reserve()
        self.activate_and_terminate(attempt)
        bucket_start = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.now - 3600))
        bucket_end = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(self.now))

        class BillingProvider:
            def __init__(self):
                self.requested_pods = []
            def pod_billing(self, pod_id, **_kwargs):
                self.requested_pods.append(pod_id)
                return {"records": [{"podId": pod_id, "startTime": bucket_start,
                                     "endTime": bucket_end, "totalAmount": 0.15}],
                        "metadata": {"query": {"podId": pod_id, "bucketSize": "hour",
                            "startTime": bucket_start, "endTime": bucket_end},
                            "recordCount": 1}}

        provider = BillingProvider()
        observation, = ProviderAdapter(provider).observe_pod_billing(
            project_id=self.plan.project.project_id,
            attempt_id=attempt.attempt_id,
            provider_pod_id="pod-1",
            observed_epoch=self.now,
            start_time=bucket_start,
            end_time=bucket_end,
        )
        self.store.record_billing_observation(observation)
        snapshot = self.store.accounting_snapshot(self.plan.project.project_id,
                                                  self.plan.approval.approval_id)
        self.assertEqual(provider.requested_pods, ["pod-1"])
        self.assertEqual(snapshot.billed_micro_usd, 150_000)
        self.assertEqual(snapshot.reserved_micro_usd, exposure)
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)["billing_complete"], 0)

    def test_posted_billing_above_approval_cap_is_preserved_and_blocks_admission(self):
        attempt, exposure = self.reserve()
        self.activate_and_terminate(attempt)
        posted = BillingObservation(
            "bill-over-cap", self.plan.project.project_id, attempt.attempt_id,
            "pod-1", 1_100_000, self.now - 1, self.now + 1,
            self.now + 2, ONE)
        self.store.record_billing_observation(posted)
        pending = self.store.accounting_snapshot(self.plan.project.project_id,
                                                 self.plan.approval.approval_id)
        self.assertEqual(pending.billed_micro_usd, 1_100_000)
        self.assertEqual(pending.reserved_micro_usd, exposure)
        self.assertEqual(pending.remaining_micro_usd, 0)

        self.store.mark_billing_complete(attempt.attempt_id, "2" * 64,
                                         self.now - 1, self.now + 1)
        settled = self.store.accounting_snapshot(self.plan.project.project_id,
                                                 self.plan.approval.approval_id)
        self.assertEqual(settled.committed_micro_usd, 1_100_000)
        self.assertEqual(settled.reserved_micro_usd, 0)
        self.assertEqual(settled.remaining_micro_usd, 0)
        with self.assertRaises(ExecutionError) as caught:
            self.reserve(number=2)
        self.assertEqual(caught.exception.code, "total_cap_exceeded")

    def test_accounting_aggregates_can_exceed_sqlite_integer_range(self):
        from runpod_experiments.execution_store import SQLITE_MAX_INTEGER

        plan = plan_for(self.now, max_slots=1)
        attempts = []
        for number in (1, 2):
            attempt, _ = self.reserve(number, plan=plan)
            self.activate_and_terminate(attempt, number)
            attempts.append((number, attempt))
        for number, attempt in attempts:
            observation = BillingObservation(
                f"bill-large-{number}", plan.project.project_id,
                attempt.attempt_id, f"pod-{number}", SQLITE_MAX_INTEGER - 1,
                self.now - 1, self.now + 1, self.now + 2,
                str(number) * 64)
            self.store.record_billing_observation(observation)

        snapshot = self.store.accounting_snapshot(
            plan.project.project_id, plan.approval.approval_id)
        expected = 2 * (SQLITE_MAX_INTEGER - 1)
        self.assertEqual(snapshot.billed_micro_usd, expected)
        self.assertEqual(snapshot.committed_micro_usd,
                         expected + 2 * 105_000)
        self.assertEqual(snapshot.remaining_micro_usd, 0)

    def test_billing_adjustments_replace_prior_amount_and_reopen_hold(self):
        attempt, exposure = self.reserve()
        self.activate_and_terminate(attempt)
        first = BillingObservation(
            "bill-1", self.plan.project.project_id, attempt.attempt_id, "pod-1",
            150_000, self.now - 1, self.now + 1800, self.now + 2000, ONE)
        self.store.record_billing_observation(first)
        prior_event_count = len(self.store.events())
        self.store.record_billing_observation(first)
        self.assertEqual(len(self.store.events()), prior_event_count)
        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        pending = reopened.accounting_snapshot(self.plan.project.project_id,
                                               self.plan.approval.approval_id)
        self.assertEqual(pending.billed_micro_usd, 150_000)
        self.assertEqual(pending.reserved_micro_usd, exposure)
        with self.assertRaises(ExecutionError) as caught:
            self.store.mark_billing_complete(attempt.attempt_id, "3" * 64,
                                             self.now + 1, self.now + 1800)
        self.assertEqual(caught.exception.code, "billing_coverage_incomplete")
        self.store.mark_billing_complete(attempt.attempt_id, "3" * 64,
                                         self.now - 1, self.now + 1800)
        self.assertEqual(self.store.get_attempt(attempt.attempt_id)[
            "billing_complete_covered_start_epoch"], self.now - 1)
        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        self.assertEqual(reopened.get_attempt(attempt.attempt_id)["exposure_micro_usd"], 0)
        settled = self.store.accounting_snapshot(self.plan.project.project_id,
                                                 self.plan.approval.approval_id)
        self.assertEqual(settled.billed_micro_usd, 150_000)
        self.assertEqual(settled.reserved_micro_usd, 0)

        adjusted = BillingObservation(
            "bill-2", self.plan.project.project_id, attempt.attempt_id, "pod-1",
            175_000, first.period_start_epoch, first.period_end_epoch,
            self.now + 2100, "4" * 64, supersedes_observation_id="bill-1")
        self.store.record_billing_observation(adjusted)
        pending = self.store.accounting_snapshot(self.plan.project.project_id,
                                                 self.plan.approval.approval_id)
        self.assertEqual(pending.billed_micro_usd, 175_000)
        self.assertEqual(pending.reserved_micro_usd, exposure)
        reopened = ExecutionStore(str(self.path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        self.assertEqual(reopened.accounting_snapshot(
            self.plan.project.project_id, self.plan.approval.approval_id).reserved_micro_usd,
            exposure)
        self.store.mark_billing_complete(attempt.attempt_id, "5" * 64,
                                         self.now - 1, self.now + 1800)
        final = self.store.accounting_snapshot(self.plan.project.project_id,
                                               self.plan.approval.approval_id)
        self.assertEqual(final.committed_micro_usd, 175_000)
        event_count = len(self.store.events())
        self.store.mark_billing_complete(attempt.attempt_id, "5" * 64,
                                         self.now - 1, self.now + 1800)
        self.assertEqual(len(self.store.events()), event_count)
        with self.assertRaises(ExecutionError) as caught:
            self.store.mark_billing_complete(attempt.attempt_id, "5" * 64,
                                             self.now - 2, self.now + 1800)
        self.assertEqual(caught.exception.code, "billing_completion_evidence_changed")
        self.assertTrue(self.store.verify_event_chain())

    def test_billing_requires_exact_pod_periods_and_adjustment_chain(self):
        attempt, _ = self.reserve()
        self.activate_and_terminate(attempt)
        bill = BillingObservation("bill-1", self.plan.project.project_id,
                                  attempt.attempt_id, "pod-1", 100_000,
                                  self.now - 1, self.now + 100, self.now + 200, ONE)
        self.store.record_billing_observation(bill)
        wrong_pod = BillingObservation("bill-wrong", self.plan.project.project_id,
                                       attempt.attempt_id, "pod-2", 10,
                                       self.now + 101, self.now + 200,
                                       self.now + 201, "2" * 64)
        with self.assertRaises(ExecutionError):
            self.store.record_billing_observation(wrong_pod)
        overlapping = BillingObservation("bill-overlap", self.plan.project.project_id,
                                         attempt.attempt_id, "pod-1", 10,
                                         self.now + 50, self.now + 200,
                                         self.now + 201, "2" * 64)
        with self.assertRaises(ExecutionError):
            self.store.record_billing_observation(overlapping)
        invalid_adjustment = BillingObservation(
            "bill-adjusted", self.plan.project.project_id, attempt.attempt_id,
            "pod-1", 110_000, self.now - 1, self.now + 101, self.now + 300,
            "3" * 64, supersedes_observation_id="bill-1")
        with self.assertRaises(ExecutionError):
            self.store.record_billing_observation(invalid_adjustment)

    def test_event_and_billing_rows_reject_mutation(self):
        attempt, _ = self.reserve()
        with closing(sqlite3.connect(self.path)) as db:
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("UPDATE execution_events SET event_type='changed'")
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("DELETE FROM execution_attempts WHERE attempt_id=?",
                           (attempt.attempt_id,))
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("UPDATE execution_attempts SET attempt_sha256=? WHERE attempt_id=?",
                           ("f" * 64, attempt.attempt_id))
            with self.assertRaises(sqlite3.IntegrityError):
                db.execute("UPDATE execution_store_meta SET controller_host='OTHER-HOST'")
        self.assertTrue(self.store.verify_event_chain())

    def test_unsupported_or_unversioned_existing_databases_are_not_reinitialized(self):
        future = self.root / "future.sqlite"
        with closing(sqlite3.connect(future)) as db:
            db.execute("PRAGMA user_version=99")
        with self.assertRaises(ExecutionError) as caught:
            ExecutionStore(str(future), project_id="synthetic-nebula",
                           controller_host="TEST-HOST")
        self.assertEqual(caught.exception.code, "unsupported_store_schema")
        with closing(sqlite3.connect(future)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0], 99)

        legacy = self.root / "legacy.sqlite"
        with closing(sqlite3.connect(legacy)) as db:
            db.execute("CREATE TABLE existing_data(value TEXT)")
        with self.assertRaises(ExecutionError) as caught:
            ExecutionStore(str(legacy), project_id="synthetic-nebula",
                           controller_host="TEST-HOST")
        self.assertEqual(caught.exception.code, "unversioned_store_not_empty")

        with_view = self.root / "legacy-view.sqlite"
        with closing(sqlite3.connect(with_view)) as db:
            db.execute("CREATE VIEW existing_view AS SELECT 1 AS value")
        with self.assertRaises(ExecutionError) as caught:
            ExecutionStore(str(with_view), project_id="synthetic-nebula",
                           controller_host="TEST-HOST")
        self.assertEqual(caught.exception.code, "unversioned_store_not_empty")

        altered = self.root / "altered.sqlite"
        ExecutionStore(str(altered), project_id="synthetic-nebula",
                       controller_host="TEST-HOST")
        with closing(sqlite3.connect(altered)) as db:
            db.execute("""CREATE TRIGGER unexpected_trigger AFTER UPDATE ON execution_attempts
                BEGIN SELECT 1; END""")
        with self.assertRaises(ExecutionError) as caught:
            ExecutionStore(str(altered), project_id="synthetic-nebula",
                           controller_host="TEST-HOST")
        self.assertEqual(caught.exception.code, "incomplete_store_schema")

    def test_separate_processes_cannot_over_admit_last_budget_or_slot(self):
        now = self.now
        child = r"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / 'tests'))
from test_execution_store import plan_for, attempt_for, pod_name
from runpod_experiments.execution_store import ExecutionStore
from runpod_experiments.errors import ExecutionError
now = int(sys.argv[2])
max_total = int(sys.argv[3])
max_slots = int(sys.argv[4])
store = ExecutionStore(sys.argv[1], project_id='synthetic-nebula',
                       controller_host='TEST-HOST', clock=lambda: now)
plan = plan_for(now, max_total=max_total, max_slots=max_slots)
attempt = attempt_for(plan, sys.argv[5], int(sys.argv[6]), now)
try:
    store.reserve_attempt(plan, attempt, pod_name(int(sys.argv[6])))
except ExecutionError as error:
    print('denied:' + error.code)
else:
    print('reserved')
"""
        for case, max_total, max_slots, expected_denial in (
                ("budget", 150_000, 2, "total_cap_exceeded"),
                ("slot", 1_000_000, 1, "project_slots_exhausted")):
            with self.subTest(case=case):
                constrained = plan_for(now, max_total=max_total, max_slots=max_slots)
                race_path = self.root / f"race-{case}.sqlite"
                children = []
                for attempt_id, number in ((f"{case}-one", 1), (f"{case}-two", 2)):
                    env = dict(os.environ)
                    env["RUNPOD_EXPERIMENTS_TEST_MODE"] = "1"
                    env["USERPROFILE"] = str(self.root)
                    env["HOME"] = str(self.root)
                    children.append(subprocess.Popen(
                        [sys.executable, "-c", child, str(race_path), str(now),
                         str(max_total), str(max_slots), attempt_id, str(number)],
                        cwd=Path(__file__).resolve().parents[1], env=env,
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
                results = []
                for process in children:
                    stdout, stderr = process.communicate(timeout=20)
                    self.assertEqual(process.returncode, 0, stderr)
                    results.append(stdout.strip())
                self.assertEqual(sum(value == "reserved" for value in results), 1, results)
                self.assertEqual(results.count(f"denied:{expected_denial}"), 1, results)
                state = ExecutionStore(
                    str(race_path), project_id=constrained.project.project_id,
                    controller_host="TEST-HOST", clock=lambda: now).accounting_snapshot(
                        constrained.project.project_id, constrained.approval.approval_id)
                self.assertEqual(state.reserved_micro_usd, 105_000)

    def test_process_exit_mid_reservation_rolls_back_all_admission_rows(self):
        crash_path = self.root / "crash.sqlite"
        child = r"""
import os, sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / 'tests'))
from test_execution_store import plan_for, attempt_for, pod_name
from runpod_experiments.execution_store import ExecutionStore
now = int(sys.argv[2])
store = ExecutionStore(sys.argv[1], project_id='synthetic-nebula',
                       controller_host='TEST-HOST', clock=lambda: now)
append = ExecutionStore._append_event
def crash_after_event(db, entity_type, entity_id, event_type, created_epoch, payload):
    append(db, entity_type, entity_id, event_type, created_epoch, payload)
    os._exit(23)
ExecutionStore._append_event = staticmethod(crash_after_event)
plan = plan_for(now)
attempt = attempt_for(plan, 'crashed-attempt', 1, now)
store.reserve_attempt(plan, attempt, pod_name(1))
"""
        env = dict(os.environ)
        env["USERPROFILE"] = str(self.root)
        env["HOME"] = str(self.root)
        process = subprocess.run(
            [sys.executable, "-c", child, str(crash_path), str(self.now)],
            cwd=Path(__file__).resolve().parents[1], env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=20)
        self.assertEqual(process.returncode, 23, process.stderr)
        reopened = ExecutionStore(str(crash_path), project_id=self.plan.project.project_id,
                                  controller_host="TEST-HOST", clock=lambda: self.now)
        with closing(sqlite3.connect(crash_path)) as db:
            for table in ("execution_approvals", "execution_jobs", "execution_plans",
                          "execution_attempts", "execution_billing", "execution_events"):
                self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)
        attempt = attempt_for(self.plan, "crashed-attempt", 1, self.now)
        self.assertEqual(reopened.reserve_attempt(self.plan, attempt, pod_name(1)), 105_000)
        self.assertTrue(reopened.verify_event_chain())

    def test_process_exit_between_transaction_writes_rolls_back_partial_state(self):
        child = r"""
import os, sqlite3, sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / 'tests'))
from test_execution_store import plan_for, attempt_for, pod_name
from runpod_experiments.contracts import BillingObservation
from runpod_experiments.execution_store import ExecutionStore
path, target_sql, action, now_arg = sys.argv[1:]
now = int(now_arg)
connect = sqlite3.connect
def traced_connect(*args, **kwargs):
    db = connect(*args, **kwargs)
    previous = [None]
    def trace(statement):
        if previous[0] is not None and target_sql in previous[0].lower():
            os._exit(24)
        previous[0] = statement.lower()
    db.set_trace_callback(trace)
    return db
sqlite3.connect = traced_connect
plan = plan_for(now)
store = ExecutionStore(path, project_id=plan.project.project_id,
                       controller_host='TEST-HOST', clock=lambda: now)
if action == 'reserve':
    attempt = attempt_for(plan, 'partial-reservation', 1, now)
    store.reserve_attempt(plan, attempt, pod_name(1))
elif action == 'billing':
    observation = BillingObservation('partial-billing', plan.project.project_id,
        'attempt-partial-billing', 'pod-partial', 150000,
        now - 1, now + 1, now + 2, '1' * 64)
    store.record_billing_observation(observation)
else:
    raise SystemExit('unknown test action')
os._exit(25)
"""
        cases = (
            ("reserve", "insert or ignore into execution_jobs"),
            ("billing", "insert into execution_billing"),
        )
        for action, target_sql in cases:
            with self.subTest(action=action):
                path = self.root / f"partial-{action}.sqlite"
                store = ExecutionStore(str(path), project_id=self.plan.project.project_id,
                                       controller_host="TEST-HOST", clock=lambda: self.now)
                attempt_id = "attempt-partial-billing"
                if action == "billing":
                    attempt = attempt_for(self.plan, attempt_id, 1, self.now)
                    store.reserve_attempt(self.plan, attempt, pod_name(1))
                    prepare_test_preflight(store, attempt_id)
                    store.claim_create(attempt_id)
                    store.bind_pod(attempt_id, "pod-partial", pod_name(1))
                    store.request_stop(attempt_id)
                    store.confirm_termination(attempt_id, "pod-partial", ONE)
                    attempt_id = attempt.attempt_id
                prior_attempt = (store.get_attempt(attempt_id)
                                 if action == "billing" else None)
                prior_events = store.events()
                prior_accounting = (store.accounting_snapshot(
                    self.plan.project.project_id, self.plan.approval.approval_id)
                    if action == "billing" else None)
                env = dict(os.environ)
                env["USERPROFILE"] = str(self.root)
                env["HOME"] = str(self.root)
                process = subprocess.run(
                    [sys.executable, "-c", child, str(path), target_sql,
                     action, str(self.now)],
                    cwd=Path(__file__).resolve().parents[1], env=env,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=True, timeout=20)
                self.assertEqual(process.returncode, 24, process.stderr)
                reopened = ExecutionStore(str(path), project_id=self.plan.project.project_id,
                                          controller_host="TEST-HOST", clock=lambda: self.now)
                self.assertEqual(reopened.events(), prior_events)
                if action == "reserve":
                    with closing(sqlite3.connect(path)) as db:
                        for table in ("execution_approvals", "execution_jobs",
                                      "execution_plans", "execution_attempts",
                                      "execution_billing", "execution_events"):
                            self.assertEqual(db.execute(
                                f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)
                else:
                    self.assertEqual(reopened.accounting_snapshot(
                        self.plan.project.project_id, self.plan.approval.approval_id),
                        prior_accounting)
                    self.assertEqual(reopened.get_attempt(attempt_id), prior_attempt)
                    with closing(sqlite3.connect(path)) as db:
                        self.assertEqual(db.execute(
                            "SELECT COUNT(*) FROM execution_billing").fetchone()[0], 0)
                self.assertTrue(reopened.verify_event_chain())


    def test_process_exit_at_lifecycle_event_boundaries_rolls_back_each_transaction(self):
        child = r"""
import os, sys
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / 'tests'))
from test_execution_store import plan_for, pod_name, ONE
from runpod_experiments.contracts import BillingObservation
from runpod_experiments.execution_store import ExecutionStore
path, target_event, target_phase, action, attempt_id, now_arg = sys.argv[1:]
now = int(now_arg)
plan = plan_for(now)
append = ExecutionStore._append_event
def exit_after_target(db, entity_type, entity_id, event_type, created_epoch, payload):
    if event_type == target_event and target_phase == 'before':
        os._exit(23)
    append(db, entity_type, entity_id, event_type, created_epoch, payload)
    if event_type == target_event and target_phase == 'after':
        os._exit(23)
ExecutionStore._append_event = staticmethod(exit_after_target)
store = ExecutionStore(path, project_id=plan.project.project_id,
                       controller_host='TEST-HOST', clock=lambda: now)
pod_id = 'pod-crash'
pod = pod_name(1)
if action == 'claim':
    store.claim_create(attempt_id)
elif action == 'bind':
    store.bind_pod(attempt_id, pod_id, pod)
elif action == 'stop':
    store.request_stop(attempt_id)
elif action == 'terminate':
    store.confirm_termination(attempt_id, pod_id, ONE)
elif action == 'billing':
    bill = BillingObservation('bill-crash', plan.project.project_id, attempt_id,
        pod_id, 150000, now - 1, now + 1, now + 2, ONE)
    store.record_billing_observation(bill)
elif action == 'billing_complete':
    store.mark_billing_complete(attempt_id, '2' * 64, now - 1, now + 1)
elif action == 'reconcile':
    store.require_reconciliation(attempt_id, 'create_timeout')
elif action == 'absence':
    store.confirm_absence(attempt_id, ONE)
elif action == 'cancel':
    store.cancel_uncreated(attempt_id)
else:
    raise SystemExit('unknown test action')
"""
        events = (
            ("claim", "create_claimed"),
            ("bind", "pod_bound"),
            ("stop", "stop_requested"),
            ("terminate", "terminated"),
            ("billing", "observed"),
            ("billing_complete", "billing_marked_complete"),
            ("reconcile", "reconciliation_required"),
            ("absence", "create_absence_confirmed"),
            ("cancel", "cancelled_before_create"),
        )
        cases = tuple((action, event, phase)
                      for action, event in events for phase in ("before", "after"))
        for action, target_event, target_phase in cases:
            with self.subTest(action=action, phase=target_phase):
                path = self.root / f"crash-{action}-{target_phase}.sqlite"
                plan = plan_for(self.now)
                attempt_id = f"attempt-{action}"
                attempt = attempt_for(plan, attempt_id, 1, self.now)
                store = ExecutionStore(str(path), project_id=plan.project.project_id,
                                       controller_host="TEST-HOST", clock=lambda: self.now)
                exposure = store.reserve_attempt(plan, attempt, pod_name(1))
                if action != "cancel":
                    prepare_test_preflight(store, attempt_id)
                    if action != "claim":
                        store.claim_create(attempt_id)
                if action in ("stop", "terminate", "billing", "billing_complete"):
                    store.bind_pod(attempt_id, "pod-crash", pod_name(1))
                if action in ("terminate", "billing", "billing_complete"):
                    store.request_stop(attempt_id)
                if action in ("billing", "billing_complete"):
                    store.confirm_termination(attempt_id, "pod-crash", ONE)
                    bill = BillingObservation(
                        "bill-crash", plan.project.project_id, attempt_id, "pod-crash",
                        150_000, self.now - 1, self.now + 1, self.now + 2, ONE)
                    if action == "billing_complete":
                        store.record_billing_observation(bill)
                if action == "absence":
                    store.require_reconciliation(attempt_id, "create_timeout")

                prior_attempt = store.get_attempt(attempt_id)
                prior_events = store.events()
                prior_accounting = store.accounting_snapshot(
                    plan.project.project_id, plan.approval.approval_id)
                env = dict(os.environ)
                env["USERPROFILE"] = str(self.root)
                env["HOME"] = str(self.root)
                process = subprocess.run(
                    [sys.executable, "-c", child, str(path), target_event, target_phase, action,
                     attempt_id, str(self.now)],
                    cwd=Path(__file__).resolve().parents[1], env=env,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=20)
                self.assertEqual(process.returncode, 23, process.stderr)
                reopened = ExecutionStore(str(path), project_id=plan.project.project_id,
                                          controller_host="TEST-HOST", clock=lambda: self.now)
                self.assertEqual(reopened.get_attempt(attempt_id), prior_attempt)
                self.assertEqual(reopened.events(), prior_events)
                self.assertEqual(reopened.accounting_snapshot(
                    plan.project.project_id, plan.approval.approval_id), prior_accounting)
                self.assertEqual(reopened.accounting_snapshot(
                    plan.project.project_id, plan.approval.approval_id).reserved_micro_usd,
                    exposure if action == "billing_complete" else prior_accounting.reserved_micro_usd)
                self.assertTrue(reopened.verify_event_chain())



class AdmissionGroupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="admission-group-test-")
        self.addCleanup(self.temp.cleanup)
        self.now = int(time.time())
        self.mono = [500.0]
        self.path = Path(self.temp.name) / "execution.sqlite"
        self.store = ExecutionStore(str(self.path), project_id="synthetic-nebula",
                                    controller_host="TEST-HOST", clock=lambda: self.now,
                                    monotonic=lambda: self.mono[0])

    def plan(self, approval_id, *, total=600_000, gpu=False, rate=300_000):
        return plan_for(self.now, max_total=total, max_slots=2, approval_slots=1,
                        max_hourly=700_000, hourly_rate=rate,
                        approval_id=approval_id, job_id="job-" + approval_id,
                        gpu=gpu)

    def group(self, plan, *, total=1_200_000, hourly=700_000,
              slots=2, runtime=3600, child_ids=None):
        return AdmissionGroupScope(
            "parallel-round", plan.project.project_id, "TEST-HOST", ZERO, ONE,
            "2" * 64, total, hourly, runtime, self.now + 7200, slots,
            tuple(child_ids or ("child-a", "child-b", "child-c")))

    def reserve(self, plan, number, *, group=None, attempt_id=None):
        attempt_id = attempt_id or f"attempt-{plan.approval.approval_id}-{number}"
        attempt = attempt_for(plan, attempt_id, number, self.now)
        return self.store.reserve_attempt(plan, attempt, pod_name(number),
                                          admission_group=group)

    def test_mixed_cpu_gpu_children_keep_independent_single_kind_plans(self):
        cpu = self.plan("child-a", gpu=False)
        gpu = self.plan("child-b", gpu=True)
        group = self.group(cpu)
        self.reserve(cpu, 1, group=group)
        self.reserve(gpu, 2, group=group)
        self.assertEqual(cpu.resource_options[0].kind, ResourceKind.CPU)
        self.assertEqual(gpu.resource_options[0].kind, ResourceKind.GPU)
        self.assertEqual(self.store.get_attempt("attempt-child-a-1")["state"], "reserved")
        self.assertEqual(self.store.get_attempt("attempt-child-b-2")["state"], "reserved")
        self.assertTrue(self.store.verify_event_chain())

    def test_parallel_runner_keeps_sibling_running_after_one_child_raises(self):
        first = self.plan("child-a")
        second = self.plan("child-b", gpu=True)
        group = self.group(first)
        first_attempt = attempt_for(first, "attempt-child-a-1", 1, self.now)
        second_attempt = attempt_for(second, "attempt-child-b-2", 2, self.now)
        self.store.reserve_attempt(first, first_attempt, pod_name(1),
                                   admission_group=group)
        self.store.reserve_attempt(second, second_attempt, pod_name(2),
                                   admission_group=group)
        workload = AttemptWorkload(
            Path("."), Path("test-key"), Path("test-known-hosts"), "/work",
            "worker.py", (), 300, ("result.json",), Path("artifacts"))
        start = threading.Barrier(2)

        def run_job(plan, first_attempt_id, *_args, **_kwargs):
            start.wait(timeout=5)
            if plan.approval.approval_id == "child-a":
                raise RuntimeError("synthetic child failure")
            item = SerialAttemptResult(
                first_attempt_id, None,
                ExecutionOutcome(OperationalStatus.SUCCEEDED,
                                 ScientificVerdict.NOT_EVALUATED,
                                 CleanupStatus.NOT_REQUIRED, BillingStatus.PENDING), ())
            return SerialJobResult(plan.job_id, (item,), "completed")

        engine = object.__new__(SerialExecutionEngine)
        engine.store = self.store
        engine.run_job = run_job
        runner = ParallelExecutionEngine(engine, self.store)
        result = runner.run_group(group, (
            ParallelJob(first, first_attempt.attempt_id, workload, Path("public-key")),
            ParallelJob(second, second_attempt.attempt_id, workload, Path("public-key")),
        ))
        self.assertEqual([item.approval_id for item in result.outcomes],
                         ["child-a", "child-b"])
        self.assertEqual(result.outcomes[0].failure_category, FailureCategory.INTERNAL)
        self.assertEqual(result.outcomes[0].error_code, "parallel_child_unhandled")
        self.assertIsNotNone(result.outcomes[1].result)

    def test_full_child_ceiling_is_committed_once_and_survives_no_create_cancel(self):
        plan = self.plan("child-a")
        group = self.group(plan, total=600_000, slots=1)
        self.reserve(plan, 1, group=group)
        self.store.cancel_uncreated("attempt-child-a-1")
        self.reserve(plan, 2, group=group)
        with closing(self.store._connect()) as db:
            row = db.execute("""SELECT COUNT(*),SUM(committed_total_micro_usd)
                FROM execution_admission_children WHERE group_id=?""",
                (group.group_id,)).fetchone()
        self.assertEqual(tuple(row), (1, 600_000))

    def test_parent_total_commits_each_child_scope_and_rolls_back_over_cap(self):
        first = self.plan("child-a", total=600_000)
        second = self.plan("child-b", total=400_000)
        group = self.group(first, total=900_000)
        self.reserve(first, 1, group=group)
        with self.assertRaises(ExecutionError) as caught:
            self.reserve(second, 2, group=group)
        self.assertEqual(caught.exception.code, "admission_group_total_cap_exceeded")
        with closing(self.store._connect()) as db:
            count = db.execute("""SELECT COUNT(*) FROM execution_admission_children
                WHERE project_id=? AND approval_id=?""",
                (self.store.project_id, second.approval.approval_id)).fetchone()[0]
        self.assertEqual(count, 0)

    def test_parent_hourly_and_slot_caps_cover_distinct_child_approvals(self):
        first = self.plan("child-a")
        second = self.plan("child-b")
        hourly_group = self.group(first, hourly=500_000)
        self.reserve(first, 1, group=hourly_group)
        with self.assertRaises(ExecutionError) as caught:
            self.reserve(second, 2, group=hourly_group)
        self.assertEqual(caught.exception.code, "admission_group_hourly_cap_exceeded")

        path = Path(self.temp.name) / "slot.sqlite"
        slot_store = ExecutionStore(str(path), project_id="synthetic-nebula",
                                    controller_host="TEST-HOST", clock=lambda: self.now,
                                    monotonic=lambda: self.mono[0])
        slot_group = self.group(first, slots=1)
        slot_store.reserve_attempt(first, attempt_for(first, "slot-a", 1, self.now),
                                   pod_name(1), admission_group=slot_group)
        with self.assertRaises(ExecutionError) as caught:
            slot_store.reserve_attempt(second, attempt_for(second, "slot-b", 2, self.now),
                                       pod_name(2), admission_group=slot_group)
        self.assertEqual(caught.exception.code, "admission_group_slots_exhausted")

    def test_child_binding_cannot_be_reused_ungrouped_or_under_changed_parent(self):
        plan = self.plan("child-a")
        group = self.group(plan)
        self.reserve(plan, 1, group=group)
        with self.assertRaises(ExecutionError) as caught:
            self.reserve(plan, 2)
        self.assertEqual(caught.exception.code, "admission_group_binding_required")
        with self.assertRaises(ExecutionError) as caught:
            self.reserve(plan, 2, group=self.group(plan, total=1_100_000))
        self.assertEqual(caught.exception.code, "admission_group_scope_changed")

    def test_parent_deadline_is_fixed_at_first_reservation_and_monotonic_rollback_fails_closed(self):
        first = self.plan("child-a")
        group = self.group(first, runtime=1500)
        attempt = replace(attempt_for(first, "attempt-child-a-1", 1, self.now),
                          deadline_epoch=self.now + 1300)
        self.store.reserve_attempt(first, attempt, pod_name(1), admission_group=group)
        self.now += 800
        self.mono[0] += 800
        second = self.plan("child-b")
        later = replace(attempt_for(second, "attempt-child-b-2", 2, self.now),
                        deadline_epoch=self.now + 1300)
        with self.assertRaises(ExecutionError) as caught:
            self.store.reserve_attempt(second, later, pod_name(2), admission_group=group)
        self.assertEqual(caught.exception.code,
                         "attempt_exceeds_admission_group_deadline")

        self.mono[0] = 0
        with self.assertRaises(ExecutionError) as caught:
            self.reserve(second, 2, group=group)
        self.assertEqual(caught.exception.code, "admission_group_clock_invalid")

    def test_create_claim_rechecks_parent_monotonic_deadline(self):
        plan = self.plan("child-a")
        group = self.group(plan, runtime=1500)
        attempt = replace(attempt_for(plan, "attempt-child-a-1", 1, self.now),
                          deadline_epoch=self.now + 1300)
        self.store.reserve_attempt(plan, attempt, pod_name(1), admission_group=group)
        prepare_test_preflight(self.store, attempt.attempt_id)
        self.now += 10
        self.mono[0] += 1500
        with self.assertRaises(ExecutionError) as caught:
            self.store.claim_create(attempt.attempt_id)
        self.assertEqual(caught.exception.code, "admission_group_expired")
        state = self.store.get_attempt(attempt.attempt_id)
        self.assertEqual(state["state"], "reserved")
        self.assertEqual(state["create_claimed"], 0)

    def test_create_claims_allow_same_parent_children_but_block_other_groups(self):
        first = self.plan("child-a")
        second = self.plan("child-b")
        group = self.group(first, child_ids=("child-a", "child-b"))
        attempts = (attempt_for(first, "claim-child-a", 1, self.now),
                    attempt_for(second, "claim-child-b", 2, self.now))
        self.store.reserve_attempt(first, attempts[0], pod_name(1),
                                   admission_group=group)
        self.store.reserve_attempt(second, attempts[1], pod_name(2),
                                   admission_group=group)
        for attempt in attempts:
            prepare_test_preflight(self.store, attempt.attempt_id)
        self.store.claim_create(attempts[0].attempt_id)
        self.store.claim_create(attempts[1].attempt_id)
        self.assertEqual([self.store.get_attempt(item.attempt_id)["state"]
                          for item in attempts], ["create_claimed", "create_claimed"])

        other_path = self.path.parent / "different-parent-claims.sqlite"
        other_store = ExecutionStore(
            str(other_path), project_id="synthetic-nebula",
            controller_host="TEST-HOST", clock=lambda: self.now,
            monotonic=lambda: self.mono[0])
        third, fourth = self.plan("child-c"), self.plan("child-d")
        group_c = self.group(third, slots=1, child_ids=("child-c",))
        group_d = replace(self.group(fourth, slots=1, child_ids=("child-d",)),
                          group_id="parallel-round-other")
        attempt_c = replace(attempt_for(third, "claim-child-c", 3, self.now),
                            attempt_number=1)
        attempt_d = replace(attempt_for(fourth, "claim-child-d", 4, self.now),
                            attempt_number=1)
        other_store.reserve_attempt(third, attempt_c, pod_name(3),
                                    admission_group=group_c)
        other_store.reserve_attempt(fourth, attempt_d, pod_name(4),
                                    admission_group=group_d)
        prepare_test_preflight(other_store, attempt_c.attempt_id)
        prepare_test_preflight(other_store, attempt_d.attempt_id)
        other_store.claim_create(attempt_c.attempt_id)
        with self.assertRaises(ExecutionError) as caught:
            other_store.claim_create(attempt_d.attempt_id)
        self.assertEqual(caught.exception.code, "project_create_already_in_flight")

    def test_group_claim_rejects_corrupt_same_group_peer_projection(self):
        first = self.plan("child-a")
        second = self.plan("child-b")
        group = self.group(first, child_ids=("child-a", "child-b"))
        attempts = (attempt_for(first, "corrupt-peer-a", 1, self.now),
                    attempt_for(second, "corrupt-peer-b", 2, self.now))
        for plan, attempt, number in zip((first, second), attempts, (1, 2)):
            self.store.reserve_attempt(plan, attempt, pod_name(number),
                                       admission_group=group)
            prepare_test_preflight(self.store, attempt.attempt_id)
        self.store.claim_create(attempts[0].attempt_id)
        with closing(sqlite3.connect(self.path)) as db:
            db.execute("""UPDATE execution_attempts
                SET state='reserved',create_claimed=0,create_claimed_epoch=NULL
                WHERE attempt_id=?""", (attempts[0].attempt_id,))
            db.commit()

        with self.assertRaises(ExecutionError) as caught:
            self.store.claim_create(attempts[1].attempt_id)
        self.assertEqual(caught.exception.code, "attempt_projection_mismatch")
        self.assertEqual(self.store.get_attempt(attempts[1].attempt_id)["state"],
                         "reserved")

    def test_separate_processes_cannot_over_admit_parent_slot_or_total_cap(self):
        child = r"""
import sys, time
from pathlib import Path
sys.path.insert(0, str(Path.cwd() / 'tests'))
from test_execution_store import plan_for, attempt_for, pod_name
from runpod_experiments.contracts import AdmissionGroupScope
from runpod_experiments.errors import ExecutionError
from runpod_experiments.execution_store import ExecutionStore
path, now_text, group_id, ready_text, start_text, approval_id, attempt_id, number_text, total_text, slots_text = sys.argv[1:]
now, number = int(now_text), int(number_text)
plan = plan_for(now, max_total=600000, max_slots=2, approval_slots=1,
                max_hourly=700000, hourly_rate=300000, approval_id=approval_id,
                job_id='job-' + approval_id)
group = AdmissionGroupScope(group_id, plan.project.project_id, 'TEST-HOST',
                            '0' * 64, '1' * 64, '2' * 64, int(total_text),
                            700000, 3600, now + 7200, int(slots_text),
                            ('race-a', 'race-b'))
store = ExecutionStore(path, project_id=plan.project.project_id,
                       controller_host='TEST-HOST', clock=lambda: now)
Path(ready_text).touch()
start = Path(start_text)
deadline = time.monotonic() + 15
while not start.exists() and time.monotonic() < deadline:
    time.sleep(.005)
if not start.exists(): raise TimeoutError('race start signal missing')
try:
    store.reserve_attempt(plan, attempt_for(plan, attempt_id, number, now),
                          pod_name(number), admission_group=group)
except ExecutionError as error:
    print('denied:' + error.code)
else:
    print('reserved')
"""
        for case, total, slots, expected in (
                ("slot", 1_200_000, 1, "admission_group_slots_exhausted"),
                ("total", 900_000, 2, "admission_group_total_cap_exceeded")):
            with self.subTest(case=case):
                case_path = self.path.parent / f"race-{case}.sqlite"
                ExecutionStore(str(case_path), project_id="synthetic-nebula",
                               controller_host="TEST-HOST", clock=lambda: self.now)
                start = self.path.parent / f"{case}.go"
                ready = [self.path.parent / f"{case}-{side}.ready" for side in ("a", "b")]
                processes = []
                for index, approval_id in enumerate(("race-a", "race-b"), start=1):
                    env = dict(os.environ)
                    env["RUNPOD_EXPERIMENTS_TEST_MODE"] = "1"
                    env["USERPROFILE"] = str(self.path.parent)
                    env["HOME"] = str(self.path.parent)
                    processes.append(subprocess.Popen(
                        [sys.executable, "-c", child, str(case_path), str(self.now),
                         "group-" + case, str(ready[index - 1]), str(start),
                         approval_id, "attempt-" + approval_id, str(index),
                         str(total), str(slots)],
                        cwd=Path(__file__).resolve().parents[1], env=env,
                        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
                deadline = time.monotonic() + 20
                while not all(path.exists() for path in ready) and time.monotonic() < deadline:
                    time.sleep(.01)
                self.assertTrue(all(path.exists() for path in ready),
                                "child processes did not reach the admission barrier")
                start.touch()
                outputs = []
                for process in processes:
                    stdout, stderr = process.communicate(timeout=30)
                    self.assertEqual(process.returncode, 0, stderr)
                    outputs.append(stdout.strip())
                self.assertEqual(outputs.count("reserved"), 1, outputs)
                self.assertEqual(outputs.count("denied:" + expected), 1, outputs)

    def _downgrade_to_v4_fixture(self, path):
        with closing(sqlite3.connect(path)) as db:
            for name in ("execution_admission_groups_no_update",
                         "execution_admission_groups_no_delete",
                         "execution_admission_children_no_update",
                         "execution_admission_children_no_delete"):
                db.execute(f"DROP TRIGGER {name}")
            db.execute("DROP INDEX execution_admission_child_group")
            db.execute("DROP TABLE execution_admission_children")
            db.execute("DROP TABLE execution_admission_groups")
            db.execute(f"PRAGMA user_version={SERIAL_STORE_SCHEMA_VERSION}")
            db.commit()

    def test_explicit_v4_migration_preserves_serial_rows_and_event_chain(self):
        plan = plan_for(self.now)
        attempt = attempt_for(plan, "legacy-cancelled", 1, self.now)
        self.store.reserve_attempt(plan, attempt, pod_name(1))
        self.store.cancel_uncreated(attempt.attempt_id)
        expected = self.store.get_attempt(attempt.attempt_id)
        self._downgrade_to_v4_fixture(self.path)

        serial = ExecutionStore(str(self.path), project_id="synthetic-nebula",
                                controller_host="TEST-HOST", clock=lambda: self.now)
        self.assertEqual(serial._schema_version, SERIAL_STORE_SCHEMA_VERSION)
        group_plan = plan_for(self.now, max_slots=2, approval_slots=1,
                              approval_id="child-a", job_id="job-child-a")
        group_attempt = attempt_for(group_plan, "attempt-child-a-1", 1, self.now)
        with self.assertRaises(ExecutionError) as caught:
            serial.reserve_attempt(
                group_plan, group_attempt, pod_name(1),
                admission_group=self.group(group_plan))
        self.assertEqual(caught.exception.code, "parallel_schema_migration_required")
        self.assertTrue(serial.migrate_to_parallel_schema())
        self.assertEqual(serial._schema_version, STORE_SCHEMA_VERSION)
        self.assertFalse(serial.migrate_to_parallel_schema())
        self.assertEqual(serial.get_attempt(attempt.attempt_id), expected)
        self.assertTrue(serial.verify_event_chain())

    def test_explicit_v4_migration_refuses_unresolved_attempt_without_mutation(self):
        plan = plan_for(self.now)
        attempt = attempt_for(plan, "legacy-reserved", 1, self.now)
        self.store.reserve_attempt(plan, attempt, pod_name(1))
        self._downgrade_to_v4_fixture(self.path)
        serial = ExecutionStore(str(self.path), project_id="synthetic-nebula",
                                controller_host="TEST-HOST", clock=lambda: self.now)
        with self.assertRaises(ExecutionError) as caught:
            serial.migrate_to_parallel_schema()
        self.assertEqual(caught.exception.code, "parallel_schema_active_attempts")
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(db.execute("PRAGMA user_version").fetchone()[0],
                             SERIAL_STORE_SCHEMA_VERSION)
            self.assertIsNone(db.execute("""SELECT 1 FROM sqlite_master
                WHERE type='table' AND name='execution_admission_groups'""").fetchone())

if __name__ == "__main__":
    unittest.main()
