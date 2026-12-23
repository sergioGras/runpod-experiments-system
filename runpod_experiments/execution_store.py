"""Versioned transactional execution state, admission and accounting ledger.

This local store coordinates cooperating processes on one authorized host. It is
not provider IAM, a cross-host lock, or a guarantee against delayed billing.
"""
from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
import re
import sqlite3
import math
import time
import uuid
from typing import Any, Iterator

from runpod_experiments.contracts import (
    AdmissionGroupScope, ApprovalScope, AttemptPlan, BillingObservation, ContractError, ExecutionPlan,
    FailureCategory, ManifestFile, PodProvisioningSpec, ProjectPolicy, QuoteObservation,
    ResourceKind, ResourceProfile, SCHEMA_VERSION, StageEvent, StageStatus,
    TransferDirection, TransferManifest,
    canonical_json_bytes, decode_document, encode_document, sha256_bytes,
    strict_json_loads, validate_attempt,
)
from runpod_experiments.errors import ExecutionError
from runpod_experiments.create_spec import (
    build_pod_create_request, pod_create_request_sha256,
)
from runpod_experiments.resource_policy import request_hash


SERIAL_STORE_SCHEMA_VERSION = 4
STORE_SCHEMA_VERSION = 6
SQLITE_MAX_INTEGER = 9_223_372_036_854_775_807
# Approval rows keep a NOT NULL indexed epoch for older store versions. A
# non-expiring owner scope is encoded as null in its immutable document and as
# the last representable UTC epoch in this projection. Attempt deadlines remain
# finite and are always the effective lifecycle bound.
NO_APPROVAL_EXPIRY_SQL_EPOCH = 253_402_300_799
_POD_ID = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")
_POD_NAME = re.compile(r"[a-z0-9][a-z0-9-]{0,127}\Z")
_PROJECT_ID = re.compile(r"[a-z][a-z0-9-]{2,63}\Z")
_HOST_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,252}\Z")
_ACTIVE_SQL = "('reserved','create_claimed','reconciliation_required','active','stopping')"
_ZERO_HASH = "0" * 64
_QUOTE_FIELDS = {
    "kind", "resource_id", "requested_units", "max_configurable_units",
    "compute_hourly_micro_usd", "storage_hourly_micro_usd", "catalog_available",
    "region_ids", "observed_epoch", "response_sha256", "memory_gb", "minimum_cuda",
    "schema_version",
}
_PROJECT_POLICY_FIELDS = {
    "project_id", "pod_name_prefixes", "namespace_registry_sha256",
    "controller_hosts", "max_active_resources", "schema_version",
}
_PROJECT_POLICY_FACTORY_FIELDS = _PROJECT_POLICY_FIELDS | {"provider_factory"}
_PROJECT_POLICY_CURRENT_FIELDS = _PROJECT_POLICY_FACTORY_FIELDS | {
    "provider_factory_module_roots",
}


def _precreate_retry_binding(max_attempts: int, max_precreate_retries: int,
                             error_codes: tuple[str, ...] | list[str]) -> str:
    material = {
        "max_attempts": max_attempts,
        "max_precreate_retries": max_precreate_retries,
        "precreate_retryable_error_codes": list(error_codes),
    }
    return sha256_bytes(canonical_json_bytes(material))


def _source_corrected_retry_binding(plan: ExecutionPlan) -> str:
    return sha256_bytes(encode_document("retry_policy", plan.retry))


def _source_corrected_retry_policy_compatible(
    prior_plan: dict[str, Any], plan: ExecutionPlan,
) -> bool:
    prior_retry = prior_plan.get("retry")
    if not isinstance(prior_retry, dict):
        return False
    current_retry = decode_document(
        encode_document("retry_policy", plan.retry), expected_kind="retry_policy")
    if "max_source_corrected_retries" not in prior_retry:
        current_retry.pop("max_source_corrected_retries", None)
    return prior_retry == current_retry


def _source_corrected_transfer_compatible(
    prior_plan: dict[str, Any], plan: ExecutionPlan,
) -> bool:
    """Allow corrected file contents only within the original transfer envelope.

    Source fixes can change hashes and file sizes. They may not add/remove a
    member, change its direction, or increase either finite byte cap. Consumers
    remain responsible for reviewing the actual source and data classifications.
    """
    prior = prior_plan.get("transfers")
    if not isinstance(prior, dict):
        return False
    try:
        current_plan = decode_document(
            encode_document("execution_plan", plan), expected_kind="execution_plan")
        current = current_plan["transfers"]
        prior_file_cap = prior["max_file_bytes"]
        prior_total_cap = prior["max_total_bytes"]
        prior_files = prior["files"]
        current_files = plan.transfers.files
        if (type(prior_file_cap) is not int or type(prior_total_cap) is not int or
                prior_file_cap != plan.transfers.max_file_bytes or
                prior_total_cap != plan.transfers.max_total_bytes or
                not isinstance(prior_files, list) or len(prior_files) != len(current_files)):
            return False
        prior_members = {}
        for item in prior_files:
            if (not isinstance(item, dict) or
                    set(item) != {"path", "sha256", "size_bytes", "direction"} or
                    not isinstance(item["path"], str) or
                    item["direction"] not in {"upload", "download"} or
                    type(item["size_bytes"]) is not int or item["size_bytes"] < 0 or
                    not isinstance(item["sha256"], str) or item["path"] in prior_members):
                return False
            prior_members[item["path"]] = item["direction"]
        current_members = {item.path: item.direction.value for item in current_files}
        if prior_members != current_members:
            return False
        if (any(item.size_bytes > prior_file_cap for item in current_files) or
                sum(item.size_bytes for item in current_files) > prior_total_cap or
                current.get("max_file_bytes") != prior_file_cap or
                current.get("max_total_bytes") != prior_total_cap):
            return False
        return True
    except (ContractError, KeyError, TypeError, ValueError):
        return False


def _source_corrected_transfer_sha256(plan_or_payload: ExecutionPlan | dict[str, Any]) -> str:
    if isinstance(plan_or_payload, ExecutionPlan):
        payload = decode_document(
            encode_document("execution_plan", plan_or_payload),
            expected_kind="execution_plan")["transfers"]
    else:
        payload = plan_or_payload.get("transfers")
    if not isinstance(payload, dict):
        raise ContractError("source-corrected transfer manifest is malformed")
    return sha256_bytes(canonical_json_bytes(payload))


def _source_corrected_failure_category(
    events: tuple[StageEvent, ...],
) -> FailureCategory | None:
    uploads = [event for event in events if event.stage == "upload"]
    workloads = [event for event in events if event.stage == "workload"]
    cleanups = [event for event in events if event.stage == "cleanup"]
    relevant = (*uploads, *workloads, *cleanups)
    if ([(event.status, event.error_code) for event in uploads] != [
            (StageStatus.STARTED, None), (StageStatus.SUCCEEDED, None)] or
            len(workloads) != 2 or
            workloads[0].status is not StageStatus.STARTED or
            workloads[0].error_code is not None or
            workloads[1].status is not StageStatus.FAILED or
            [(event.status, event.error_code) for event in cleanups] != [
                (StageStatus.STARTED, None), (StageStatus.SUCCEEDED, None)] or
            [event.sequence for event in relevant] != sorted(
                event.sequence for event in relevant) or
            len({event.sequence for event in relevant}) != len(relevant)):
        return None
    if any(event.stage in {"setup", "collection"} and
           event.status is StageStatus.FAILED for event in events):
        return None
    failure = (workloads[1].failure_category, workloads[1].error_code)
    allowed = {
        (FailureCategory.WORKLOAD_FAILURE, "workload_exit_nonzero"),
        # A transient supervisor-state read can fail the workload stage after
        # the worker starts. Consumers must still provide their reviewed
        # no-result/source-correction evidence, and this store requires a
        # complete upload and confirmed cleanup lifecycle.
        (FailureCategory.RECONCILIATION_REQUIRED, "supervisor_state_unavailable"),
        # Older engines also reported supervisor state predicate failures using
        # this code. A corrected source and complete cleanup proof are required.
        (FailureCategory.RECONCILIATION_REQUIRED, "supervisor_heartbeat_stale"),
        # A consumer may deliberately stop a workload after finding a controller
        # defect. It must attest to the stop and lack of an accepted result.
        (FailureCategory.RECONCILIATION_REQUIRED, "supervisor_stopping"),
    }
    return failure[0] if failure in allowed else None


def _approval_expiry_sql_epoch(value: int | None) -> int:
    return NO_APPROVAL_EXPIRY_SQL_EPOCH if value is None else value


def _project_policy_from_payload(value: Any) -> ProjectPolicy:
    """Parse current and pre-provider-factory project policy payloads."""
    if (not isinstance(value, dict) or set(value) not in (
            _PROJECT_POLICY_FIELDS, _PROJECT_POLICY_FACTORY_FIELDS,
            _PROJECT_POLICY_CURRENT_FIELDS)):
        raise ContractError("stored project policy is malformed")
    return ProjectPolicy(
        project_id=value["project_id"],
        pod_name_prefixes=tuple(value["pod_name_prefixes"]),
        namespace_registry_sha256=value["namespace_registry_sha256"],
        controller_hosts=tuple(value["controller_hosts"]),
        max_active_resources=value["max_active_resources"],
        schema_version=value["schema_version"],
        **({"provider_factory": value["provider_factory"]}
           if "provider_factory" in value else {}),
        **({"provider_factory_module_roots": tuple(
                value["provider_factory_module_roots"])}
           if "provider_factory_module_roots" in value else {}),
    )


def _project_policy_digest(value: dict[str, Any], policy: ProjectPolicy) -> str:
    """Verify the exact old or current approved policy representation."""
    if "provider_factory_module_roots" in value:
        document = encode_document("project_policy", policy)
    else:
        # Existing v3 plans contain a policy without one or both factory
        # fields. Keep the exact approved representation/hash valid; omitted
        # fields retain their historical defaults when resuming an attempt.
        document = canonical_json_bytes({
            "kind": "project_policy", "payload": value,
            "schema_version": policy.schema_version,
        })
    return sha256_bytes(document)


def _execution_plan_matches_document(stored: bytes, plan: ExecutionPlan) -> bool:
    """Match a typed plan while preserving the pre-factory v3 representation."""
    try:
        stored_payload = decode_document(stored, expected_kind="execution_plan")
        supplied_payload = decode_document(
            encode_document("execution_plan", plan), expected_kind="execution_plan")
        stored_project = stored_payload.get("project")
        supplied_project = supplied_payload.get("project")
        if not isinstance(stored_project, dict) or not isinstance(supplied_project, dict):
            return False
        stored_retry = stored_payload.get("retry")
        supplied_retry = supplied_payload.get("retry")
        if not isinstance(stored_retry, dict) or not isinstance(supplied_retry, dict):
            return False
        if "max_source_corrected_retries" not in stored_retry:
            if supplied_retry.get("max_source_corrected_retries") != 0:
                return False
            supplied_retry.pop("max_source_corrected_retries")
        if "provider_factory" not in stored_project:
            if (supplied_project.get("provider_factory") !=
                    "runpod_experiments.provider_factory:default_provider_factory" or
                    supplied_project.get("provider_factory_module_roots") != []):
                return False
            supplied_project.pop("provider_factory")
            supplied_project.pop("provider_factory_module_roots")
        elif "provider_factory_module_roots" not in stored_project:
            if supplied_project.get("provider_factory_module_roots") != []:
                return False
            supplied_project.pop("provider_factory_module_roots")
        compatible = canonical_json_bytes({
            "kind": "execution_plan", "payload": supplied_payload,
            "schema_version": SCHEMA_VERSION,
        })
        return stored == compatible
    except (ContractError, TypeError, ValueError):
        return False


def _quote_from_payload(value: Any) -> QuoteObservation:
    if not isinstance(value, dict) or set(value) != _QUOTE_FIELDS:
        raise ContractError("stored quote observation is malformed")
    return QuoteObservation(
        kind=ResourceKind(value["kind"]), resource_id=value["resource_id"],
        requested_units=value["requested_units"],
        max_configurable_units=value["max_configurable_units"],
        compute_hourly_micro_usd=value["compute_hourly_micro_usd"],
        storage_hourly_micro_usd=value["storage_hourly_micro_usd"],
        catalog_available=value["catalog_available"],
        region_ids=tuple(value["region_ids"]), observed_epoch=value["observed_epoch"],
        response_sha256=value["response_sha256"], memory_gb=value["memory_gb"],
        minimum_cuda=value["minimum_cuda"],
        schema_version=value["schema_version"],
    )


def _stage_event_from_payload(value: Any) -> StageEvent:
    """Parse and hash-check the typed event nested in the store event chain."""
    fields = {"stage_event_sha256", "stage_event_document"}
    if not isinstance(value, dict) or set(value) != fields or not isinstance(
            value["stage_event_document"], dict):
        raise ContractError("stored stage event is malformed")
    document = canonical_json_bytes(value["stage_event_document"])
    if sha256_bytes(document) != value["stage_event_sha256"]:
        raise ContractError("stored stage event digest differs")
    payload = decode_document(document, expected_kind="stage_event")
    required = {"event_id", "job_id", "attempt_id", "sequence", "occurred_epoch",
                "stage", "status", "failure_category", "error_code",
                "evidence_sha256", "schema_version"}
    if not isinstance(payload, dict) or set(payload) != required:
        raise ContractError("stored stage event document is malformed")
    try:
        return StageEvent(
            event_id=payload["event_id"], job_id=payload["job_id"],
            attempt_id=payload["attempt_id"], sequence=payload["sequence"],
            occurred_epoch=payload["occurred_epoch"], stage=payload["stage"],
            status=StageStatus(payload["status"]),
            failure_category=(FailureCategory(payload["failure_category"])
                              if payload["failure_category"] is not None else None),
            error_code=payload["error_code"],
            evidence_sha256=tuple(payload["evidence_sha256"]),
            schema_version=payload["schema_version"],
        )
    except (ContractError, TypeError, ValueError):
        raise ContractError("stored stage event document is invalid") from None


def _admission_group_from_row(row: sqlite3.Row) -> AdmissionGroupScope:
    raw = bytes(row["document"])
    try:
        payload = decode_document(raw, expected_kind="admission_group_scope")
        required = {
            "group_id", "project_id", "controller_host", "approval_evidence_sha256",
            "objective_sha256", "disclosure_sha256", "max_total_micro_usd",
            "max_hourly_micro_usd", "max_runtime_seconds", "expires_epoch",
            "max_active_resources", "child_approval_ids", "schema_version",
        }
        if (not isinstance(payload, dict) or set(payload) != required or
                not isinstance(payload.get("child_approval_ids"), list)):
            raise ContractError("stored admission group is malformed")
        scope = AdmissionGroupScope(
            group_id=payload["group_id"], project_id=payload["project_id"],
            controller_host=payload["controller_host"],
            approval_evidence_sha256=payload["approval_evidence_sha256"],
            objective_sha256=payload["objective_sha256"],
            disclosure_sha256=payload["disclosure_sha256"],
            max_total_micro_usd=payload["max_total_micro_usd"],
            max_hourly_micro_usd=payload["max_hourly_micro_usd"],
            max_runtime_seconds=payload["max_runtime_seconds"],
            expires_epoch=payload["expires_epoch"],
            max_active_resources=payload["max_active_resources"],
            child_approval_ids=tuple(payload["child_approval_ids"]),
            schema_version=payload["schema_version"],
        )
        columns = (
            row["group_id"] == scope.group_id and
            row["project_id"] == scope.project_id and
            row["max_total_micro_usd"] == scope.max_total_micro_usd and
            row["max_hourly_micro_usd"] == scope.max_hourly_micro_usd and
            row["max_runtime_seconds"] == scope.max_runtime_seconds and
            row["expires_epoch"] == scope.expires_epoch and
            row["max_active_resources"] == scope.max_active_resources
        )
        if (not columns or sha256_bytes(raw) != row["scope_sha256"] or
                encode_document("admission_group_scope", scope) != raw):
            raise ContractError("stored admission group digest or projection differs")
        return scope
    except (ContractError, TypeError, ValueError, KeyError):
        raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                             "admission_group_record_invalid") from None


@dataclass(frozen=True, slots=True)
class AccountingSnapshot:
    project_id: str
    approval_id: str
    max_total_micro_usd: int
    max_hourly_micro_usd: int
    billed_micro_usd: int
    reserved_micro_usd: int
    committed_micro_usd: int
    remaining_micro_usd: int
    active_resources: int
    active_hourly_micro_usd: int


class ExecutionStore:
    """File-backed, schema-pinned SQLite state for one project's execution work."""

    def __init__(self, path: str, *, project_id: str, controller_host: str,
                 clock=time.time, monotonic=time.monotonic, timeout_seconds: int = 15):
        if not isinstance(path, str) or not path.strip():
            raise ValueError("A dedicated execution-store path is required")
        if not isinstance(project_id, str) or _PROJECT_ID.fullmatch(project_id) is None:
            raise ValueError("A valid project_id is required")
        if not isinstance(controller_host, str) or _HOST_ID.fullmatch(controller_host) is None:
            raise ValueError("A valid controller_host identity is required")
        if type(timeout_seconds) is not int or timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be a positive integer")
        self.path = str(Path(path).resolve())
        self.project_id = project_id
        self.controller_host = controller_host
        self._clock = clock
        self._monotonic = monotonic
        self._timeout_seconds = timeout_seconds
        self._schema_version = 0
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=self._timeout_seconds, isolation_level=None)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys = ON")
        db.execute("PRAGMA synchronous = FULL")
        db.execute(f"PRAGMA busy_timeout = {self._timeout_seconds * 1000}")
        return db

    def _now(self) -> int:
        value = self._clock()
        if (isinstance(value, bool) or not isinstance(value, (int, float)) or
                not math.isfinite(value) or value < 0 or value > SQLITE_MAX_INTEGER):
            raise ExecutionError(FailureCategory.INTERNAL, "clock_invalid")
        return int(value)

    def _enable_wal(self, db: sqlite3.Connection) -> None:
        # SQLite can return SQLITE_BUSY immediately while two controllers try
        # to switch the same fresh database to WAL. Retry only that transition;
        # the schema lock below then serializes initialization as usual.
        deadline = time.monotonic() + self._timeout_seconds
        db.execute("PRAGMA busy_timeout = 0")
        try:
            while True:
                try:
                    db.execute("PRAGMA journal_mode=WAL")
                    return
                except sqlite3.OperationalError as error:
                    code = getattr(error, "sqlite_errorcode", None)
                    base_code = code & 0xFF if isinstance(code, int) else None
                    if base_code is None:
                        message = str(error).lower()
                        retryable = "locked" in message or "busy" in message
                    else:
                        retryable = base_code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                    remaining = deadline - time.monotonic()
                    if not retryable or remaining <= 0:
                        raise
                    time.sleep(min(0.05, remaining))
        finally:
            db.execute(f"PRAGMA busy_timeout = {self._timeout_seconds * 1000}")

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    @staticmethod
    def _parallel_schema_statements() -> tuple[str, ...]:
        return (
            """CREATE TABLE execution_admission_groups (
                project_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                scope_sha256 TEXT NOT NULL,
                document BLOB NOT NULL,
                max_total_micro_usd INTEGER NOT NULL,
                max_hourly_micro_usd INTEGER NOT NULL,
                max_runtime_seconds INTEGER NOT NULL,
                expires_epoch INTEGER NOT NULL,
                max_active_resources INTEGER NOT NULL,
                armed_epoch INTEGER NOT NULL,
                armed_monotonic REAL NOT NULL,
                PRIMARY KEY(project_id, group_id))""",
            """CREATE TABLE execution_admission_children (
                project_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                approval_id TEXT NOT NULL,
                committed_total_micro_usd INTEGER NOT NULL,
                PRIMARY KEY(project_id, approval_id),
                FOREIGN KEY(project_id, group_id)
                  REFERENCES execution_admission_groups(project_id, group_id),
                FOREIGN KEY(project_id, approval_id)
                  REFERENCES execution_approvals(project_id, approval_id))""",
            "CREATE INDEX execution_admission_child_group ON execution_admission_children(project_id, group_id)",
            """CREATE TRIGGER execution_admission_groups_no_update BEFORE UPDATE ON execution_admission_groups
                BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
            """CREATE TRIGGER execution_admission_groups_no_delete BEFORE DELETE ON execution_admission_groups
                BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
            """CREATE TRIGGER execution_admission_children_no_update BEFORE UPDATE ON execution_admission_children
                BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
            """CREATE TRIGGER execution_admission_children_no_delete BEFORE DELETE ON execution_admission_children
                BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
        )

    def _initialize(self) -> None:
        with closing(sqlite3.connect(self.path, timeout=self._timeout_seconds,
                                     isolation_level=None)) as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
            views = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='view'")}
            required = {"execution_store_meta", "execution_approvals", "execution_jobs", "execution_plans",
                        "execution_attempts", "execution_billing", "execution_events"}
            parallel_tables = {"execution_admission_groups", "execution_admission_children"}
            if version not in (0, SERIAL_STORE_SCHEMA_VERSION, STORE_SCHEMA_VERSION):
                raise ExecutionError(FailureCategory.INTERNAL, "unsupported_store_schema")
            if version in (SERIAL_STORE_SCHEMA_VERSION, STORE_SCHEMA_VERSION):
                expected_tables = (required if version == SERIAL_STORE_SCHEMA_VERSION
                                   else required | parallel_tables)
                if tables != expected_tables or views:
                    raise ExecutionError(FailureCategory.INTERNAL, "incomplete_store_schema")
                required_columns = {
                    "execution_store_meta": {"singleton", "project_id", "controller_host"},
                    "execution_approvals": {"project_id", "approval_id", "scope_sha256", "policy_sha256",
                        "document", "max_total_micro_usd", "max_hourly_micro_usd",
                        "max_active_resources", "expires_epoch"},
                    "execution_jobs": {"project_id", "job_id", "approval_id"},
                    "execution_plans": {"plan_sha256", "project_id", "job_id", "document"},
                    "execution_attempts": {"attempt_id", "project_id", "job_id", "approval_id",
                        "plan_sha256", "attempt_sha256", "attempt_document", "attempt_number",
                        "pod_name", "pod_id", "state", "create_claimed",
                        "project_max_active_resources", "approval_max_active_resources",
                        "hourly_micro_usd", "initial_exposure_micro_usd", "exposure_micro_usd",
                        "billing_complete", "billing_complete_evidence_sha256",
                        "billing_complete_covered_start_epoch", "billing_complete_covered_end_epoch",
                        "create_claimed_epoch", "terminated_epoch", "created_epoch", "deadline_epoch"},
                    "execution_billing": {"observation_id", "attempt_id", "project_id",
                        "provider_pod_id", "amount_micro_usd", "period_start_epoch",
                        "period_end_epoch", "observed_epoch", "evidence_sha256",
                        "supersedes_observation_id", "document"},
                    "execution_events": {"sequence", "entity_type", "entity_id", "event_type",
                        "created_epoch", "previous_sha256", "payload", "payload_sha256",
                        "event_sha256"},
                }
                meta = db.execute("""SELECT project_id,controller_host FROM execution_store_meta
                    WHERE singleton=1""").fetchone()
                if meta is None:
                    raise ExecutionError(FailureCategory.INTERNAL, "incomplete_store_schema")
                if (meta[0] != self.project_id or meta[1] != self.controller_host):
                    raise ExecutionError(FailureCategory.AUTHORIZATION, "store_identity_mismatch")
                trigger_names = {row[0] for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='trigger'")}
                required_triggers = {
                    "execution_store_meta_no_update", "execution_store_meta_no_delete",
                    "execution_events_no_update", "execution_events_no_delete",
                    "execution_billing_no_update", "execution_billing_no_delete",
                    "execution_plans_no_update", "execution_plans_no_delete",
                    "execution_approvals_no_update", "execution_approvals_no_delete",
                    "execution_jobs_no_update", "execution_jobs_no_delete",
                    "execution_attempts_identity_immutable", "execution_attempts_no_delete",
                }
                if version == STORE_SCHEMA_VERSION:
                    required_columns.update({
                        "execution_admission_groups": {
                            "project_id", "group_id", "scope_sha256", "document",
                            "max_total_micro_usd", "max_hourly_micro_usd",
                            "max_runtime_seconds", "expires_epoch", "max_active_resources",
                            "armed_epoch", "armed_monotonic"},
                        "execution_admission_children": {
                            "project_id", "group_id", "approval_id",
                            "committed_total_micro_usd"},
                    })
                    required_triggers.update({
                        "execution_admission_groups_no_update",
                        "execution_admission_groups_no_delete",
                        "execution_admission_children_no_update",
                        "execution_admission_children_no_delete",
                    })
                for table, columns in required_columns.items():
                    found = {row[1] for row in db.execute(f"PRAGMA table_info({table})")}
                    if not columns.issubset(found):
                        raise ExecutionError(FailureCategory.INTERNAL, "incomplete_store_schema")
                if trigger_names != required_triggers:
                    raise ExecutionError(FailureCategory.INTERNAL, "incomplete_store_schema")
                self._schema_version = version
                db.commit()
                return
            if tables or views:
                # The schema may have committed between these separate reads
                # while another process initialized this same fresh path.
                if db.execute("PRAGMA user_version").fetchone()[0] in (
                        SERIAL_STORE_SCHEMA_VERSION, STORE_SCHEMA_VERSION):
                    return self._initialize()
                raise ExecutionError(FailureCategory.INTERNAL, "unversioned_store_not_empty")

            self._enable_wal(db)
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN EXCLUSIVE")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
            views = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='view'")}
            if version in (SERIAL_STORE_SCHEMA_VERSION, STORE_SCHEMA_VERSION):
                db.commit()
                return self._initialize()
            if version != 0 or tables or views:
                raise ExecutionError(FailureCategory.INTERNAL, "unversioned_store_not_empty")

            try:
                statements = (
                    """CREATE TABLE execution_store_meta (
                        singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                        project_id TEXT NOT NULL,
                        controller_host TEXT NOT NULL)""",
                    """CREATE TABLE execution_approvals (
                        project_id TEXT NOT NULL,
                        approval_id TEXT NOT NULL,
                        scope_sha256 TEXT NOT NULL,
                        policy_sha256 TEXT NOT NULL,
                        document BLOB NOT NULL,
                        max_total_micro_usd INTEGER NOT NULL,
                        max_hourly_micro_usd INTEGER NOT NULL,
                        max_active_resources INTEGER NOT NULL,
                        expires_epoch INTEGER NOT NULL,
                        PRIMARY KEY(project_id, approval_id))""",
                    """CREATE TABLE execution_jobs (
                        project_id TEXT NOT NULL,
                        job_id TEXT NOT NULL,
                        approval_id TEXT NOT NULL,
                        PRIMARY KEY(project_id, job_id),
                        FOREIGN KEY(project_id, approval_id)
                          REFERENCES execution_approvals(project_id, approval_id))""",
                    """CREATE TABLE execution_plans (
                        plan_sha256 TEXT PRIMARY KEY,
                        project_id TEXT NOT NULL,
                        job_id TEXT NOT NULL,
                        document BLOB NOT NULL,
                        FOREIGN KEY(project_id, job_id)
                          REFERENCES execution_jobs(project_id, job_id))""",
                    """CREATE TABLE execution_attempts (
                        attempt_id TEXT PRIMARY KEY,
                        project_id TEXT NOT NULL,
                        job_id TEXT NOT NULL,
                        approval_id TEXT NOT NULL,
                        plan_sha256 TEXT NOT NULL,
                        attempt_sha256 TEXT NOT NULL,
                        attempt_document BLOB NOT NULL,
                        attempt_number INTEGER NOT NULL,
                        pod_name TEXT NOT NULL,
                        pod_id TEXT UNIQUE,
                        state TEXT NOT NULL,
                        create_claimed INTEGER NOT NULL CHECK(create_claimed IN (0,1)),
                        project_max_active_resources INTEGER NOT NULL,
                        approval_max_active_resources INTEGER NOT NULL,
                        hourly_micro_usd INTEGER NOT NULL,
                        initial_exposure_micro_usd INTEGER NOT NULL,
                        exposure_micro_usd INTEGER NOT NULL,
                        billing_complete INTEGER NOT NULL CHECK(billing_complete IN (0,1)),
                        billing_complete_evidence_sha256 TEXT,
                        billing_complete_covered_start_epoch INTEGER,
                        billing_complete_covered_end_epoch INTEGER,
                        create_claimed_epoch INTEGER,
                        terminated_epoch INTEGER,
                        created_epoch INTEGER NOT NULL,
                        deadline_epoch INTEGER NOT NULL,
                        UNIQUE(project_id, pod_name),
                        UNIQUE(project_id, job_id, attempt_number),
                        FOREIGN KEY(project_id, job_id)
                          REFERENCES execution_jobs(project_id, job_id),
                        FOREIGN KEY(plan_sha256) REFERENCES execution_plans(plan_sha256))""",
                    """CREATE TABLE execution_billing (
                        observation_id TEXT PRIMARY KEY,
                        attempt_id TEXT NOT NULL,
                        project_id TEXT NOT NULL,
                        provider_pod_id TEXT NOT NULL,
                        amount_micro_usd INTEGER NOT NULL,
                        period_start_epoch INTEGER NOT NULL,
                        period_end_epoch INTEGER NOT NULL,
                        observed_epoch INTEGER NOT NULL,
                        evidence_sha256 TEXT NOT NULL,
                        supersedes_observation_id TEXT UNIQUE,
                        document BLOB NOT NULL,
                        FOREIGN KEY(attempt_id) REFERENCES execution_attempts(attempt_id),
                        FOREIGN KEY(supersedes_observation_id)
                          REFERENCES execution_billing(observation_id))""",
                    """CREATE TABLE execution_events (
                        sequence INTEGER PRIMARY KEY,
                        entity_type TEXT NOT NULL,
                        entity_id TEXT NOT NULL,
                        event_type TEXT NOT NULL,
                        created_epoch INTEGER NOT NULL,
                        previous_sha256 TEXT NOT NULL,
                        payload BLOB NOT NULL,
                        payload_sha256 TEXT NOT NULL,
                        event_sha256 TEXT NOT NULL UNIQUE)""",
                    "CREATE INDEX execution_attempt_scope ON execution_attempts(project_id, approval_id, state)",
                    "CREATE INDEX execution_billing_attempt ON execution_billing(attempt_id)",
                    """CREATE TRIGGER execution_events_no_update BEFORE UPDATE ON execution_events
                        BEGIN SELECT RAISE(ABORT, 'append_only'); END""",
                    """CREATE TRIGGER execution_events_no_delete BEFORE DELETE ON execution_events
                        BEGIN SELECT RAISE(ABORT, 'append_only'); END""",
                    """CREATE TRIGGER execution_billing_no_update BEFORE UPDATE ON execution_billing
                        BEGIN SELECT RAISE(ABORT, 'append_only'); END""",
                    """CREATE TRIGGER execution_billing_no_delete BEFORE DELETE ON execution_billing
                        BEGIN SELECT RAISE(ABORT, 'append_only'); END""",
                    """CREATE TRIGGER execution_plans_no_update BEFORE UPDATE ON execution_plans
                        BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                    """CREATE TRIGGER execution_plans_no_delete BEFORE DELETE ON execution_plans
                        BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                    """CREATE TRIGGER execution_approvals_no_update BEFORE UPDATE ON execution_approvals
                        BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                    """CREATE TRIGGER execution_approvals_no_delete BEFORE DELETE ON execution_approvals
                        BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                    """CREATE TRIGGER execution_jobs_no_update BEFORE UPDATE ON execution_jobs
                        BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                    """CREATE TRIGGER execution_jobs_no_delete BEFORE DELETE ON execution_jobs
                        BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                    """CREATE TRIGGER execution_attempts_no_delete BEFORE DELETE ON execution_attempts
                        BEGIN SELECT RAISE(ABORT, 'append_only'); END""",
                    """CREATE TRIGGER execution_attempts_identity_immutable
                        BEFORE UPDATE OF attempt_id,project_id,job_id,approval_id,plan_sha256,
                        attempt_sha256,attempt_document,attempt_number,pod_name,
                        project_max_active_resources,approval_max_active_resources,
                        hourly_micro_usd,initial_exposure_micro_usd,created_epoch,deadline_epoch
                        ON execution_attempts BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                    """CREATE TRIGGER execution_store_meta_no_update BEFORE UPDATE ON execution_store_meta
                        BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                    """CREATE TRIGGER execution_store_meta_no_delete BEFORE DELETE ON execution_store_meta
                        BEGIN SELECT RAISE(ABORT, 'immutable'); END""",
                ) + self._parallel_schema_statements()
                for statement in statements:
                    db.execute(statement)
                db.execute("""INSERT INTO execution_store_meta(singleton,project_id,controller_host)
                    VALUES (1,?,?)""", (self.project_id, self.controller_host))
                db.execute(f"PRAGMA user_version = {STORE_SCHEMA_VERSION}")
                db.commit()
                self._schema_version = STORE_SCHEMA_VERSION
            except BaseException:
                db.rollback()
                raise

    def migrate_to_parallel_schema(self) -> bool:
        """Explicitly add parent admission tables to a reconciled serial v4 store.

        Opening a v4 store never invokes this migration. It preserves every
        serial row and refuses while any resource or billing record is
        unresolved. Old package versions intentionally reject the resulting
        v5 store, so callers must perform this at a reviewed cutover boundary.
        """
        with self._transaction() as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version == STORE_SCHEMA_VERSION:
                self._schema_version = STORE_SCHEMA_VERSION
                return False
            if version != SERIAL_STORE_SCHEMA_VERSION:
                raise ExecutionError(FailureCategory.INTERNAL,
                                     "parallel_schema_migration_unsupported")
            meta = db.execute("""SELECT project_id,controller_host FROM execution_store_meta
                WHERE singleton=1""").fetchone()
            if meta is None or (meta["project_id"], meta["controller_host"]) != (
                    self.project_id, self.controller_host):
                raise ExecutionError(FailureCategory.AUTHORIZATION,
                                     "store_identity_mismatch")
            if db.execute(f"SELECT 1 FROM execution_attempts WHERE state IN {_ACTIVE_SQL} LIMIT 1").fetchone():
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "parallel_schema_active_attempts")
            if db.execute("SELECT 1 FROM execution_attempts WHERE billing_complete=0 LIMIT 1").fetchone():
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "parallel_schema_pending_billing")
            for statement in self._parallel_schema_statements():
                db.execute(statement)
            integrity = db.execute("PRAGMA integrity_check").fetchone()
            if integrity is None or integrity[0] != "ok":
                raise ExecutionError(FailureCategory.INTERNAL,
                                     "parallel_schema_integrity_failed")
            db.execute(f"PRAGMA user_version = {STORE_SCHEMA_VERSION}")
        self._schema_version = STORE_SCHEMA_VERSION
        self._initialize()
        return True

    @staticmethod
    def _ensure_sqlite_int(value: int, name: str) -> int:
        if type(value) is not int or not 0 <= value <= SQLITE_MAX_INTEGER:
            raise ExecutionError(FailureCategory.CONFIGURATION, f"{name}_out_of_range")
        return value

    @staticmethod
    def _sum(values: list[int]) -> int:
        # Persisted values are individually bounded by SQLite's integer range,
        # but actual posted charges can exceed an approved total across rows.
        # Python integers preserve that aggregate so over-cap costs remain visible.
        return sum(values)

    def _admission_group_deadline(self, row: sqlite3.Row, now: int) -> int:
        mono = self._monotonic()
        if (isinstance(mono, bool) or not isinstance(mono, (int, float)) or
                not math.isfinite(mono) or mono < 0 or mono < row["armed_monotonic"]):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "admission_group_clock_invalid")
        elapsed = max(0, now - row["armed_epoch"], mono - row["armed_monotonic"])
        deadline = min(row["expires_epoch"],
                       row["armed_epoch"] + row["max_runtime_seconds"])
        if elapsed >= row["max_runtime_seconds"] or now >= deadline:
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "admission_group_expired")
        return deadline

    @staticmethod
    def _append_event(db: sqlite3.Connection, entity_type: str, entity_id: str,
                      event_type: str, created_epoch: int, payload: dict[str, Any]) -> None:
        previous_row = db.execute(
            "SELECT sequence, event_sha256 FROM execution_events ORDER BY sequence DESC LIMIT 1"
        ).fetchone()
        sequence = 1 if previous_row is None else previous_row["sequence"] + 1
        previous_sha256 = _ZERO_HASH if previous_row is None else previous_row["event_sha256"]
        payload_bytes = canonical_json_bytes(payload)
        payload_sha256 = sha256_bytes(payload_bytes)
        event_material = {
            "sequence": sequence, "entity_type": entity_type, "entity_id": entity_id,
            "event_type": event_type, "created_epoch": created_epoch,
            "previous_sha256": previous_sha256, "payload_sha256": payload_sha256,
        }
        event_sha256 = sha256_bytes(canonical_json_bytes(event_material))
        db.execute("""INSERT INTO execution_events(sequence,entity_type,entity_id,event_type,
            created_epoch,previous_sha256,payload,payload_sha256,event_sha256)
            VALUES (?,?,?,?,?,?,?,?,?)""",
            (sequence, entity_type, entity_id, event_type, created_epoch,
             previous_sha256, payload_bytes, payload_sha256, event_sha256))

    def _verify_extra_retry_reservation(
        self, db: sqlite3.Connection, plan: ExecutionPlan, attempt: AttemptPlan,
    ) -> None:
        """Admit an extra ordinal only from the typed proof for its prior attempt."""
        if attempt.attempt_number <= plan.retry.max_attempts:
            return
        extra = attempt.attempt_number - plan.retry.max_attempts
        if extra > (plan.retry.max_precreate_retries +
                    plan.retry.max_source_corrected_retries):
            raise ExecutionError(FailureCategory.CONFIGURATION, "retry_limit_exceeded")
        rows = db.execute("""SELECT attempt_id,attempt_number,state,pod_id,create_claimed,
            exposure_micro_usd,billing_complete,attempt_sha256 FROM execution_attempts
            WHERE project_id=? AND job_id=? ORDER BY attempt_number""",
            (plan.project.project_id, plan.job_id)).fetchall()
        if (len(rows) != attempt.attempt_number - 1 or
                any(row["attempt_number"] != index
                    for index, row in enumerate(rows, start=1))):
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "precreate_retry_attempt_sequence_invalid")
        prior_precreate_retries = 0
        prior_source_corrected_retries = 0
        for extra_number in range(plan.retry.max_attempts + 1,
                                  attempt.attempt_number):
            previous = rows[extra_number - 2]
            retry_proofs = db.execute("""SELECT event_type FROM execution_events
                WHERE entity_type='attempt_retry' AND entity_id=? AND event_type IN (
                    'failure_recorded','source_corrected_failure_recorded')
                ORDER BY sequence""", (previous["attempt_id"],)).fetchall()
            if len(retry_proofs) != 1:
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "retry_extra_history_invalid")
            if retry_proofs[0]["event_type"] == "failure_recorded":
                prior_precreate_retries += 1
            else:
                prior_source_corrected_retries += 1
        prior = rows[-1] if rows else None
        if prior is None or prior["attempt_number"] != attempt.attempt_number - 1:
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "retry_prior_attempt_not_terminal")
        lifecycle = db.execute("""SELECT event_type FROM execution_events
            WHERE entity_type='attempt' AND entity_id=? ORDER BY sequence""",
            (prior["attempt_id"],)).fetchall()
        lifecycle_types = [item["event_type"] for item in lifecycle]
        if prior["create_claimed"] == 0:
            if (prior["state"] != "cancelled" or prior["pod_id"] is not None or
                    prior["exposure_micro_usd"] != 0 or prior["billing_complete"] != 1 or
                    not lifecycle_types or lifecycle_types[-1] != "cancelled_before_create" or
                    lifecycle_types.count("cancelled_before_create") != 1 or
                    "create_claimed" in lifecycle_types or "pod_bound" in lifecycle_types):
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "precreate_retry_lifecycle_invalid")
            proof_type = "failure_recorded"
        else:
            if (prior["state"] != "terminated" or prior["pod_id"] is None or
                    "create_claimed" not in lifecycle_types or
                    lifecycle_types.count("terminated") != 1):
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "source_corrected_retry_lifecycle_invalid")
            proof_type = "source_corrected_failure_recorded"
        if (proof_type == "failure_recorded" and
                prior_precreate_retries >= plan.retry.max_precreate_retries):
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "precreate_retry_limit_exceeded")
        if (proof_type == "source_corrected_failure_recorded" and
                prior_source_corrected_retries >=
                plan.retry.max_source_corrected_retries):
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "source_corrected_retry_limit_exceeded")
        proof_rows = db.execute("""SELECT sequence,payload FROM execution_events
            WHERE entity_type='attempt_retry' AND entity_id=? AND event_type=?
            ORDER BY sequence""", (prior["attempt_id"], proof_type)).fetchall()
        if len(proof_rows) != 1:
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "precreate_retry_evidence_missing" if proof_type ==
                                 "failure_recorded" else "source_corrected_retry_evidence_missing")
        try:
            proof = strict_json_loads(bytes(proof_rows[0]["payload"]))
        except (TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "precreate_retry_evidence_malformed" if proof_type ==
                                 "failure_recorded" else "source_corrected_retry_evidence_malformed") from None
        if prior["create_claimed"] == 0:
            expected_binding = _precreate_retry_binding(
                plan.retry.max_attempts, plan.retry.max_precreate_retries,
                plan.retry.precreate_retryable_error_codes)
            required = {
                "approval_id", "approval_scope_sha256", "attempt_number",
                "attempt_sha256", "error_code", "evidence_sha256",
                "failure_category", "retry_policy_sha256",
            }
            valid = (
                isinstance(proof, dict) and set(proof) == required and
                proof.get("approval_id") == plan.approval.approval_id and
                proof.get("approval_scope_sha256") == sha256_bytes(
                    encode_document("approval_scope", plan.approval)) and
                proof.get("attempt_number") == prior["attempt_number"] and
                proof.get("attempt_sha256") == prior["attempt_sha256"] and
                proof.get("failure_category") == FailureCategory.RESOURCE_MISMATCH.value and
                proof.get("error_code") in plan.retry.precreate_retryable_error_codes and
                proof.get("retry_policy_sha256") == expected_binding and
                isinstance(proof.get("evidence_sha256"), str) and
                re.fullmatch(r"[0-9a-f]{64}", proof["evidence_sha256"]) is not None)
        else:
            required = {
                "approval_id", "approval_scope_sha256", "attempt_number",
                "attempt_sha256", "error_code", "evidence_sha256",
                "failure_category", "prior_source_sha256", "retry_source_sha256",
                "prior_transfer_manifest_sha256", "retry_transfer_manifest_sha256",
                "retry_policy_sha256",
            }
            stage_rows = db.execute("""SELECT payload FROM execution_events
                WHERE entity_type='stage' AND entity_id=? AND event_type='stage_event'
                ORDER BY sequence""", (prior["attempt_id"],)).fetchall()
            try:
                stage_events = tuple(_stage_event_from_payload(
                    strict_json_loads(bytes(item["payload"]))) for item in stage_rows)
            except (ContractError, TypeError, ValueError):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "retry_stage_evidence_malformed") from None
            source_failure_category = _source_corrected_failure_category(stage_events)
            prior_plan_row = db.execute("""SELECT p.document FROM execution_attempts a
                JOIN execution_plans p ON p.plan_sha256=a.plan_sha256
                WHERE a.attempt_id=? AND a.project_id=?""",
                (prior["attempt_id"], self.project_id)).fetchone()
            try:
                prior_plan = decode_document(bytes(prior_plan_row["document"]),
                                             expected_kind="execution_plan")
                prior_source = prior_plan["source_sha256"]
            except (ContractError, KeyError, TypeError, ValueError):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "retry_source_binding_malformed") from None
            valid = (
                isinstance(proof, dict) and set(proof) == required and
                proof.get("approval_id") == plan.approval.approval_id and
                proof.get("approval_scope_sha256") == sha256_bytes(
                    encode_document("approval_scope", plan.approval)) and
                proof.get("attempt_number") == prior["attempt_number"] and
                proof.get("attempt_sha256") == prior["attempt_sha256"] and
                proof.get("error_code") == "source_corrected_workload_failure" and
                source_failure_category is not None and
                proof.get("failure_category") == source_failure_category.value and
                proof.get("prior_source_sha256") == prior_source and
                proof.get("retry_source_sha256") == plan.source_sha256 and
                prior_source != plan.source_sha256 and
                _source_corrected_retry_policy_compatible(prior_plan, plan) and
                _source_corrected_transfer_compatible(prior_plan, plan) and
                proof.get("prior_transfer_manifest_sha256") ==
                _source_corrected_transfer_sha256(prior_plan) and
                proof.get("retry_transfer_manifest_sha256") ==
                _source_corrected_transfer_sha256(plan) and
                proof.get("retry_policy_sha256") == _source_corrected_retry_binding(plan) and
                isinstance(proof.get("evidence_sha256"), str) and
                re.fullmatch(r"[0-9a-f]{64}", proof["evidence_sha256"]) is not None)
        if not valid:
            raise ExecutionError(
                FailureCategory.CONFIGURATION,
                "precreate_retry_evidence_mismatch" if proof_type == "failure_recorded"
                else "source_corrected_retry_evidence_mismatch")

    def reserve_attempt(self, plan: ExecutionPlan, attempt: AttemptPlan, pod_name: str,
                        *, admission_group: AdmissionGroupScope | None = None) -> int:
        """Atomically persist provenance, a slot, cost exposure and optional parent admission."""
        validate_attempt(plan, attempt)
        if (plan.project.project_id != self.project_id or
                plan.approval.controller_host != self.controller_host):
            raise ExecutionError(FailureCategory.AUTHORIZATION, "store_identity_mismatch")
        if (not isinstance(pod_name, str) or _POD_NAME.fullmatch(pod_name) is None or
                not any(pod_name.startswith(prefix) and len(pod_name) > len(prefix)
                        for prefix in plan.project.pod_name_prefixes)):
            raise ExecutionError(FailureCategory.AUTHORIZATION, "pod_name_outside_project")
        if pod_create_request_sha256(
                plan.provisioning, attempt.selected_resource,
                attempt.selected_region, pod_name) != attempt.request_sha256:
            raise ExecutionError(FailureCategory.CONFIGURATION, "create_request_digest_mismatch")
        now = self._now()
        if (attempt.created_epoch > now or now >= attempt.deadline_epoch or
                (plan.approval.expires_epoch is not None and
                 now >= plan.approval.expires_epoch)):
            raise ExecutionError(FailureCategory.CONFIGURATION, "attempt_time_invalid")
        scope = plan.approval
        if not isinstance(scope, ApprovalScope):
            raise ContractError("plan approval is malformed")
        if admission_group is not None:
            if not isinstance(admission_group, AdmissionGroupScope):
                raise ContractError("admission_group must be an AdmissionGroupScope")
            if (admission_group.project_id != plan.project.project_id or
                    admission_group.controller_host != self.controller_host or
                    scope.approval_id not in admission_group.child_approval_ids or
                    scope.max_active_resources != 1 or
                    admission_group.max_active_resources > plan.project.max_active_resources):
                raise ExecutionError(FailureCategory.AUTHORIZATION,
                                     "admission_group_scope_mismatch")
            if self._schema_version < STORE_SCHEMA_VERSION:
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "parallel_schema_migration_required")
            if admission_group.expires_epoch <= now:
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "admission_group_expired")
        self._ensure_sqlite_int(attempt.attempt_number, "attempt_number")
        self._ensure_sqlite_int(attempt.created_epoch, "attempt_created_epoch")
        self._ensure_sqlite_int(attempt.deadline_epoch, "attempt_deadline_epoch")
        persisted_approval_expiry = self._ensure_sqlite_int(
            _approval_expiry_sql_epoch(scope.expires_epoch), "approval_expiry")
        rate = self._ensure_sqlite_int(attempt.selected_resource.hourly_micro_usd, "hourly_rate")
        seconds = attempt.runtime_seconds + attempt.cleanup_reserve_seconds
        exposure = self._ensure_sqlite_int((rate * seconds + 3599) // 3600, "exposure")
        max_total = self._ensure_sqlite_int(scope.max_total_micro_usd, "total_cap")
        max_hourly = self._ensure_sqlite_int(scope.max_hourly_micro_usd, "hourly_cap")
        if admission_group is not None:
            for field in ("max_total_micro_usd", "max_hourly_micro_usd",
                          "max_runtime_seconds", "expires_epoch"):
                self._ensure_sqlite_int(getattr(admission_group, field),
                                        "admission_group_" + field)
        group_document = (encode_document("admission_group_scope", admission_group)
                          if admission_group is not None else None)
        group_hash = sha256_bytes(group_document) if group_document is not None else None
        scope_document = encode_document("approval_scope", scope)
        policy_document = encode_document("project_policy", plan.project)
        plan_document = encode_document("execution_plan", plan)
        attempt_document = encode_document("attempt_plan", attempt)
        scope_hash = sha256_bytes(scope_document)
        policy_hash = sha256_bytes(policy_document)
        plan_hash = sha256_bytes(plan_document)
        if (attempt.attempt_number > plan.retry.max_attempts and
                not self.verify_event_chain()):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "event_chain_invalid")

        with self._transaction() as db:
            db.execute("""INSERT OR IGNORE INTO execution_approvals(
                project_id,approval_id,scope_sha256,policy_sha256,document,
                max_total_micro_usd,max_hourly_micro_usd,max_active_resources,expires_epoch)
                VALUES (?,?,?,?,?,?,?,?,?)""",
                (plan.project.project_id, scope.approval_id, scope_hash, policy_hash,
                 scope_document, max_total, max_hourly, scope.max_active_resources,
                 persisted_approval_expiry))
            stored_scope = db.execute("""SELECT scope_sha256,policy_sha256,expires_epoch FROM execution_approvals
                WHERE project_id=? AND approval_id=?""",
                (plan.project.project_id, scope.approval_id)).fetchone()
            if (stored_scope is None or stored_scope["scope_sha256"] != scope_hash or
                    stored_scope["policy_sha256"] != policy_hash or
                    stored_scope["expires_epoch"] != persisted_approval_expiry):
                raise ExecutionError(FailureCategory.AUTHORIZATION, "approval_scope_changed")

            group_row = None
            group_child = None
            if self._schema_version >= STORE_SCHEMA_VERSION:
                group_child = db.execute("""SELECT group_id,committed_total_micro_usd
                    FROM execution_admission_children WHERE project_id=? AND approval_id=?""",
                    (plan.project.project_id, scope.approval_id)).fetchone()
                if group_child is not None and (admission_group is None or
                        group_child["group_id"] != admission_group.group_id):
                    raise ExecutionError(FailureCategory.AUTHORIZATION,
                                         "admission_group_binding_required")
            if admission_group is not None:
                if group_child is None and db.execute("""SELECT 1 FROM execution_attempts
                    WHERE project_id=? AND approval_id=? LIMIT 1""",
                    (plan.project.project_id, scope.approval_id)).fetchone():
                    raise ExecutionError(FailureCategory.AUTHORIZATION,
                                         "admission_group_child_already_used")
                group_row = db.execute("""SELECT * FROM execution_admission_groups
                    WHERE project_id=? AND group_id=?""",
                    (plan.project.project_id, admission_group.group_id)).fetchone()
                if group_row is None:
                    mono = self._monotonic()
                    if (isinstance(mono, bool) or not isinstance(mono, (int, float)) or
                            not math.isfinite(mono) or mono < 0):
                        raise ExecutionError(FailureCategory.INTERNAL,
                                             "admission_group_clock_invalid")
                    db.execute("""INSERT INTO execution_admission_groups(
                        project_id,group_id,scope_sha256,document,max_total_micro_usd,
                        max_hourly_micro_usd,max_runtime_seconds,expires_epoch,
                        max_active_resources,armed_epoch,armed_monotonic)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                        (plan.project.project_id, admission_group.group_id, group_hash,
                         group_document, admission_group.max_total_micro_usd,
                         admission_group.max_hourly_micro_usd,
                         admission_group.max_runtime_seconds, admission_group.expires_epoch,
                         admission_group.max_active_resources, now, mono))
                    group_row = db.execute("""SELECT * FROM execution_admission_groups
                        WHERE project_id=? AND group_id=?""",
                        (plan.project.project_id, admission_group.group_id)).fetchone()
                    self._append_event(db, "admission_group", admission_group.group_id,
                                       "armed", now,
                                       {"scope_sha256": group_hash,
                                        "project_id": plan.project.project_id})
                elif (group_row["scope_sha256"] != group_hash or
                      bytes(group_row["document"]) != group_document):
                    raise ExecutionError(FailureCategory.AUTHORIZATION,
                                         "admission_group_scope_changed")
                else:
                    _admission_group_from_row(group_row)
                group_deadline = self._admission_group_deadline(group_row, now)
                if attempt.deadline_epoch > group_deadline:
                    raise ExecutionError(FailureCategory.CONFIGURATION,
                                         "attempt_exceeds_admission_group_deadline")
                if group_child is None:
                    committed = self._sum([row[0] for row in db.execute("""SELECT
                        committed_total_micro_usd FROM execution_admission_children
                        WHERE project_id=? AND group_id=?""",
                        (plan.project.project_id, admission_group.group_id)).fetchall()])
                    if committed + max_total > admission_group.max_total_micro_usd:
                        raise ExecutionError(FailureCategory.CONFIGURATION,
                                             "admission_group_total_cap_exceeded")
                    db.execute("""INSERT INTO execution_admission_children(
                        project_id,group_id,approval_id,committed_total_micro_usd)
                        VALUES (?,?,?,?)""",
                        (plan.project.project_id, admission_group.group_id,
                         scope.approval_id, max_total))
                    self._append_event(db, "admission_group", admission_group.group_id,
                                       "child_bound", now,
                                       {"approval_id": scope.approval_id,
                                        "committed_total_micro_usd": max_total})
                else:
                    if group_child["committed_total_micro_usd"] != max_total:
                        raise ExecutionError(FailureCategory.AUTHORIZATION,
                                             "admission_group_child_scope_changed")

            db.execute("""INSERT OR IGNORE INTO execution_jobs(project_id,job_id,approval_id)
                VALUES (?,?,?)""", (plan.project.project_id, plan.job_id, scope.approval_id))
            job = db.execute("SELECT approval_id FROM execution_jobs WHERE project_id=? AND job_id=?",
                             (plan.project.project_id, plan.job_id)).fetchone()
            if job is None or job["approval_id"] != scope.approval_id:
                raise ExecutionError(FailureCategory.AUTHORIZATION, "job_approval_changed")
            db.execute("INSERT OR IGNORE INTO execution_plans(plan_sha256,project_id,job_id,document) VALUES (?,?,?,?)",
                       (plan_hash, plan.project.project_id, plan.job_id, plan_document))
            stored_plan = db.execute("SELECT document FROM execution_plans WHERE plan_sha256=?",
                                     (plan_hash,)).fetchone()
            if stored_plan is None or bytes(stored_plan["document"]) != plan_document:
                raise ExecutionError(FailureCategory.INTERNAL, "plan_digest_collision")
            self._verify_extra_retry_reservation(db, plan, attempt)

            duplicate = db.execute("""SELECT attempt_sha256,attempt_document,pod_name,
                exposure_micro_usd FROM execution_attempts WHERE attempt_id=?""",
                                   (attempt.attempt_id,)).fetchone()
            if duplicate:
                if (duplicate["attempt_sha256"] == sha256_bytes(attempt_document) and
                        bytes(duplicate["attempt_document"]) == attempt_document and
                        duplicate["pod_name"] == pod_name):
                    return duplicate["exposure_micro_usd"]
                raise ExecutionError(FailureCategory.CONFIGURATION, "attempt_id_conflict")

            active_rows = db.execute(f"""SELECT project_max_active_resources
                FROM execution_attempts WHERE project_id=? AND state IN {_ACTIVE_SQL}""",
                (plan.project.project_id,)).fetchall()
            slot_limit = min([plan.project.max_active_resources] +
                             [row["project_max_active_resources"] for row in active_rows])
            if len(active_rows) + 1 > slot_limit:
                raise ExecutionError(FailureCategory.CONFIGURATION, "project_slots_exhausted")
            if admission_group is not None:
                group_active = db.execute(f"""SELECT a.hourly_micro_usd
                    FROM execution_attempts a JOIN execution_admission_children c
                      ON c.project_id=a.project_id AND c.approval_id=a.approval_id
                    WHERE c.project_id=? AND c.group_id=? AND a.state IN {_ACTIVE_SQL}""",
                    (plan.project.project_id, admission_group.group_id)).fetchall()
                if len(group_active) + 1 > admission_group.max_active_resources:
                    raise ExecutionError(FailureCategory.CONFIGURATION,
                                         "admission_group_slots_exhausted")
                group_hourly = self._sum([row["hourly_micro_usd"] for row in group_active])
                if group_hourly + rate > admission_group.max_hourly_micro_usd:
                    raise ExecutionError(FailureCategory.CONFIGURATION,
                                         "admission_group_hourly_cap_exceeded")
            scope_active = db.execute(f"""SELECT COUNT(*) FROM execution_attempts
                WHERE project_id=? AND approval_id=? AND state IN {_ACTIVE_SQL}""",
                (plan.project.project_id, scope.approval_id)).fetchone()[0]
            if scope_active + 1 > scope.max_active_resources:
                raise ExecutionError(FailureCategory.CONFIGURATION, "approval_slots_exhausted")
            active_hourly = self._sum([row["hourly_micro_usd"] for row in db.execute(
                f"""SELECT hourly_micro_usd FROM execution_attempts
                    WHERE project_id=? AND approval_id=? AND state IN {_ACTIVE_SQL}""",
                (plan.project.project_id, scope.approval_id)).fetchall()])
            if active_hourly + rate > max_hourly:
                raise ExecutionError(FailureCategory.CONFIGURATION, "hourly_cap_exceeded")

            bill_rows = db.execute("""SELECT b.amount_micro_usd FROM execution_billing b
                JOIN execution_attempts a ON a.attempt_id=b.attempt_id
                WHERE a.project_id=? AND a.approval_id=? AND NOT EXISTS (
                    SELECT 1 FROM execution_billing successor
                    WHERE successor.supersedes_observation_id=b.observation_id)""",
                (plan.project.project_id, scope.approval_id)).fetchall()
            billed = self._sum([row["amount_micro_usd"] for row in bill_rows])
            exposures = db.execute("""SELECT exposure_micro_usd FROM execution_attempts
                WHERE project_id=? AND approval_id=?""",
                (plan.project.project_id, scope.approval_id)).fetchall()
            reserved = self._sum([row["exposure_micro_usd"] for row in exposures])
            if billed + reserved + exposure > max_total:
                raise ExecutionError(FailureCategory.CONFIGURATION, "total_cap_exceeded")

            try:
                db.execute("""INSERT INTO execution_attempts(
                    attempt_id,project_id,job_id,approval_id,plan_sha256,attempt_sha256,
                    attempt_document,attempt_number,pod_name,pod_id,state,create_claimed,
                    project_max_active_resources,approval_max_active_resources,hourly_micro_usd,
                    initial_exposure_micro_usd,exposure_micro_usd,billing_complete,
                    billing_complete_evidence_sha256,billing_complete_covered_start_epoch,
                    billing_complete_covered_end_epoch,create_claimed_epoch,terminated_epoch,
                    created_epoch,deadline_epoch)
                    VALUES (?,?,?,?,?,?,?,?,?,NULL,'reserved',0,?,?,?,?,?,0,NULL,NULL,NULL,NULL,NULL,?,?)""",
                    (attempt.attempt_id, plan.project.project_id, plan.job_id, scope.approval_id,
                     plan_hash, sha256_bytes(attempt_document), attempt_document,
                     attempt.attempt_number, pod_name, plan.project.max_active_resources,
                     scope.max_active_resources, rate, exposure, exposure,
                     attempt.created_epoch, attempt.deadline_epoch))
            except sqlite3.IntegrityError:
                raise ExecutionError(FailureCategory.CONFIGURATION, "attempt_scope_conflict") from None
            self._append_event(db, "attempt", attempt.attempt_id, "reserved", now,
                               {"project_id": plan.project.project_id, "job_id": plan.job_id,
                                "approval_id": scope.approval_id, "pod_name": pod_name,
                                "plan_sha256": plan_hash,
                                "attempt_sha256": sha256_bytes(attempt_document),
                                "exposure_micro_usd": exposure,
                                "hourly_micro_usd": rate})
        return exposure

    def claim_create(self, attempt_id: str, *, max_preflight_age_seconds: int = 60) -> None:
        """Consume one fresh, hash-bound preflight before one provider create."""
        if type(max_preflight_age_seconds) is not int or not 1 <= max_preflight_age_seconds <= 3600:
            raise ValueError("max_preflight_age_seconds must be between 1 and 3600")
        self.verify_attempt_lifecycle_projection(attempt_id)
        verified_group_id = None
        verified_group_peer_ids = set()
        if self._schema_version >= STORE_SCHEMA_VERSION:
            with closing(self._connect()) as db:
                binding = db.execute("""SELECT c.group_id
                    FROM execution_attempts a
                    JOIN execution_admission_children c
                      ON c.project_id=a.project_id AND c.approval_id=a.approval_id
                    WHERE a.attempt_id=? AND a.project_id=?""",
                    (attempt_id, self.project_id)).fetchone()
            if binding is not None:
                verified_group_id = binding["group_id"]
                verified_group_peer_ids = {
                    peer["attempt_id"]
                    for peer in self.admission_group_peer_attempts(attempt_id)
                }
        now = self._now()
        with self._transaction() as db:
            row = db.execute("""SELECT a.state,a.create_claimed,a.deadline_epoch,
                a.project_id,a.approval_id,a.attempt_sha256,a.attempt_document,s.expires_epoch
                FROM execution_attempts a JOIN execution_approvals s
                ON s.project_id=a.project_id AND s.approval_id=a.approval_id
                WHERE a.attempt_id=?""", (attempt_id,)).fetchone()
            if row is None or row["state"] != "reserved" or row["create_claimed"] != 0:
                raise ExecutionError(FailureCategory.AMBIGUOUS_OPERATION, "create_claim_unavailable")
            if now >= row["deadline_epoch"] or now >= row["expires_epoch"]:
                raise ExecutionError(FailureCategory.CONFIGURATION, "attempt_expired_before_create")
            admission_group_id = None
            if self._schema_version >= STORE_SCHEMA_VERSION:
                group = db.execute("""SELECT g.* FROM execution_admission_groups g
                    JOIN execution_admission_children c
                      ON c.project_id=g.project_id AND c.group_id=g.group_id
                    WHERE c.project_id=? AND c.approval_id=?""",
                    (row["project_id"], row["approval_id"])).fetchone()
                if group is not None:
                    group_scope = _admission_group_from_row(group)
                    if (group_scope.project_id != row["project_id"] or
                            group_scope.controller_host != self.controller_host or
                            row["approval_id"] not in group_scope.child_approval_ids):
                        raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                             "admission_group_attempt_binding_invalid")
                    group_deadline = self._admission_group_deadline(group, now)
                    if row["deadline_epoch"] > group_deadline:
                        raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                             "attempt_admission_group_deadline_mismatch")
                    admission_group_id = group_scope.group_id
            if admission_group_id != verified_group_id:
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "admission_group_binding_changed")
            preflight = db.execute("""SELECT created_epoch,payload FROM execution_events
                WHERE entity_type='attempt' AND entity_id=? AND event_type='create_preflight_checked'
                ORDER BY sequence DESC LIMIT 1""", (attempt_id,)).fetchone()
            if preflight is None:
                raise ExecutionError(FailureCategory.CONFIGURATION, "create_preflight_missing")
            try:
                payload = strict_json_loads(bytes(preflight["payload"]))
                attempt_payload = decode_document(bytes(row["attempt_document"]),
                                                  expected_kind="attempt_plan")
                quote_document = payload.get("quote_document") if isinstance(payload, dict) else None
                quote = _quote_from_payload(decode_document(
                    canonical_json_bytes(quote_document), expected_kind="quote_observation"))
                quote_digest = sha256_bytes(encode_document("quote_observation", quote))
            except (ContractError, TypeError, ValueError, AttributeError):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "create_preflight_malformed") from None
            created_epoch = preflight["created_epoch"]
            if (not isinstance(payload, dict) or payload.get("attempt_sha256") != row["attempt_sha256"] or
                    payload.get("supervisor_attempt_sha256") != row["attempt_sha256"] or
                    payload.get("request_sha256") != attempt_payload.get("request_sha256") or
                    payload.get("quote_sha256") != quote_digest or
                    type(created_epoch) is not int or created_epoch > now or
                    now - created_epoch > max_preflight_age_seconds or
                    quote.observed_epoch > now or now - quote.observed_epoch > max_preflight_age_seconds):
                raise ExecutionError(FailureCategory.CONFIGURATION, "create_preflight_stale")
            in_flight = db.execute("""SELECT attempt_id FROM execution_attempts
                WHERE project_id=? AND attempt_id<>? AND state IN
                  ('create_claimed','reconciliation_required','active','stopping')""",
                (row["project_id"], attempt_id)).fetchall()
            if (admission_group_id is None and in_flight or
                    admission_group_id is not None and any(
                        item["attempt_id"] not in verified_group_peer_ids
                        for item in in_flight)):
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "project_create_already_in_flight")
            db.execute("""UPDATE execution_attempts SET state='create_claimed',create_claimed=1,
                create_claimed_epoch=? WHERE attempt_id=?""", (now, attempt_id))
            self._append_event(db, "attempt", attempt_id, "create_claimed", now, {})

    def require_reconciliation(self, attempt_id: str, reason_code: str) -> None:
        if not isinstance(reason_code, str) or re.fullmatch(r"[a-z][a-z0-9_.-]{0,63}", reason_code) is None:
            raise ValueError("reason_code must be a sanitized identifier")
        now = self._now()
        with self._transaction() as db:
            row = db.execute("SELECT state,create_claimed FROM execution_attempts WHERE attempt_id=?",
                             (attempt_id,)).fetchone()
            if row is None or row["state"] not in (
                    "create_claimed", "active", "stopping", "reconciliation_required") or row["create_claimed"] != 1:
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED, "attempt_not_reconcilable")
            if row["state"] == "reconciliation_required":
                latest = db.execute("""SELECT payload FROM execution_events
                    WHERE entity_type='attempt' AND entity_id=? AND event_type='reconciliation_required'
                    ORDER BY sequence DESC LIMIT 1""", (attempt_id,)).fetchone()
                if latest is not None and strict_json_loads(bytes(latest["payload"])) == {
                        "reason_code": reason_code}:
                    return
            db.execute("UPDATE execution_attempts SET state='reconciliation_required' WHERE attempt_id=?",
                       (attempt_id,))
            self._append_event(db, "attempt", attempt_id, "reconciliation_required", now,
                               {"reason_code": reason_code})

    def bind_pod(self, attempt_id: str, pod_id: str, pod_name: str) -> None:
        if not isinstance(pod_id, str) or _POD_ID.fullmatch(pod_id) is None:
            raise ExecutionError(FailureCategory.RESOURCE_MISMATCH, "provider_pod_id_invalid")
        now = self._now()
        with self._transaction() as db:
            row = db.execute("""SELECT a.project_id,a.pod_name,a.pod_id,a.state,a.create_claimed,
                p.document FROM execution_attempts a JOIN execution_plans p ON p.plan_sha256=a.plan_sha256
                WHERE a.attempt_id=?""", (attempt_id,)).fetchone()
            if row is None or row["create_claimed"] != 1 or row["state"] not in (
                    "create_claimed", "reconciliation_required", "active"):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED, "attempt_not_bindable")
            plan_payload = decode_document(bytes(row["document"]), expected_kind="execution_plan")
            project = plan_payload.get("project")
            prefixes = project.get("pod_name_prefixes") if isinstance(project, dict) else None
            if (pod_name != row["pod_name"] or not isinstance(prefixes, list) or not any(
                    isinstance(prefix, str) and pod_name.startswith(prefix) and len(pod_name) > len(prefix)
                    for prefix in prefixes)):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED, "provider_pod_identity_mismatch")
            if row["pod_id"] not in (None, pod_id):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED, "provider_pod_id_changed")
            if row["pod_id"] is None or row["state"] == "reconciliation_required":
                db.execute("UPDATE execution_attempts SET pod_id=?,state='active' WHERE attempt_id=?",
                           (pod_id, attempt_id))
                self._append_event(db, "attempt", attempt_id,
                                   "pod_bound" if row["pod_id"] is None else "pod_reconciled_active", now,
                                   {"provider_pod_id": pod_id, "pod_name": pod_name})

    def confirm_absence(self, attempt_id: str, evidence_sha256: str) -> None:
        """Record caller-verified absence after exact provider reconciliation.

        The caller must enforce repeated, scoped provider observations before this
        method releases a never-bound create hold or records termination.
        """
        if not isinstance(evidence_sha256, str) or re.fullmatch(r"[0-9a-f]{64}", evidence_sha256) is None:
            raise ValueError("A SHA-256 absence evidence digest is required")
        now = self._now()
        with self._transaction() as db:
            row = db.execute("""SELECT pod_id,state,create_claimed FROM execution_attempts
                WHERE attempt_id=?""", (attempt_id,)).fetchone()
            if row is None:
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "attempt_not_reconcilable")
            if row["state"] in ("cancelled", "terminated"):
                terminal_event = "create_absence_confirmed" if row["pod_id"] is None else "termination_absence_confirmed"
                prior = db.execute("""SELECT payload FROM execution_events WHERE entity_type='attempt'
                    AND entity_id=? AND event_type=? ORDER BY sequence DESC LIMIT 1""",
                                   (attempt_id, terminal_event)).fetchone()
                if prior is not None and strict_json_loads(bytes(prior["payload"])) == {
                        "provider_pod_id": row["pod_id"], "evidence_sha256": evidence_sha256}:
                    return
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "attempt_not_reconcilable")
            if row["state"] != "reconciliation_required" or row["create_claimed"] != 1:
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "attempt_not_reconcilable")
            if row["pod_id"] is None:
                db.execute("""UPDATE execution_attempts SET state='cancelled',billing_complete=1,
                    exposure_micro_usd=0 WHERE attempt_id=?""", (attempt_id,))
                outcome = "create_absence_confirmed"
            else:
                db.execute("""UPDATE execution_attempts SET state='terminated',terminated_epoch=?
                    WHERE attempt_id=?""", (now, attempt_id))
                outcome = "termination_absence_confirmed"
            self._append_event(db, "attempt", attempt_id, outcome, now,
                               {"provider_pod_id": row["pod_id"],
                                "evidence_sha256": evidence_sha256})

    def request_stop(self, attempt_id: str) -> None:
        now = self._now()
        with self._transaction() as db:
            state = db.execute("SELECT state FROM execution_attempts WHERE attempt_id=?",
                                (attempt_id,)).fetchone()
            if state is not None and state["state"] == "stopping":
                return
            changed = db.execute("UPDATE execution_attempts SET state='stopping' WHERE attempt_id=? AND state='active'",
                                 (attempt_id,)).rowcount
            if changed != 1:
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED, "attempt_not_active")
            self._append_event(db, "attempt", attempt_id, "stop_requested", now, {})

    def confirm_termination(self, attempt_id: str, pod_id: str, evidence_sha256: str) -> None:
        if not isinstance(evidence_sha256, str) or re.fullmatch(r"[0-9a-f]{64}", evidence_sha256) is None:
            raise ValueError("A SHA-256 termination evidence digest is required")
        now = self._now()
        with self._transaction() as db:
            row = db.execute("SELECT pod_id,state FROM execution_attempts WHERE attempt_id=?",
                             (attempt_id,)).fetchone()
            if row is not None and row["state"] == "terminated" and row["pod_id"] == pod_id:
                prior = db.execute("""SELECT payload FROM execution_events WHERE entity_type='attempt'
                    AND entity_id=? AND event_type='terminated' ORDER BY sequence DESC LIMIT 1""",
                                   (attempt_id,)).fetchone()
                if prior is not None and strict_json_loads(bytes(prior["payload"])) == {
                        "provider_pod_id": pod_id, "evidence_sha256": evidence_sha256}:
                    return
            changed = db.execute("""UPDATE execution_attempts SET state='terminated',terminated_epoch=?
                WHERE attempt_id=? AND pod_id=? AND state='stopping'""",
                (now, attempt_id, pod_id)).rowcount
            if changed != 1:
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED, "termination_identity_mismatch")
            self._append_event(db, "attempt", attempt_id, "terminated", now,
                               {"provider_pod_id": pod_id, "evidence_sha256": evidence_sha256})

    def cancel_uncreated(self, attempt_id: str) -> None:
        now = self._now()
        with self._transaction() as db:
            state = db.execute("SELECT state,create_claimed FROM execution_attempts WHERE attempt_id=?",
                                (attempt_id,)).fetchone()
            if state is not None and state["state"] == "cancelled" and state["create_claimed"] == 0:
                return
            changed = db.execute("""UPDATE execution_attempts SET state='cancelled',
                exposure_micro_usd=0,billing_complete=1 WHERE attempt_id=?
                AND state='reserved' AND create_claimed=0""", (attempt_id,)).rowcount
            if changed != 1:
                raise ExecutionError(FailureCategory.AMBIGUOUS_OPERATION, "create_may_have_been_sent")
            self._append_event(db, "attempt", attempt_id, "cancelled_before_create", now, {})

    def record_precreate_failure(
        self, attempt_id: str, error_code: str, *,
        failure_category: FailureCategory, evidence_sha256: str,
        plan: ExecutionPlan | None = None,
    ) -> None:
        """Record an allowlisted pre-create failure for a bounded later reservation.

        The event is separate from the lifecycle projection. It never turns an
        ambiguous or claimed create into a retryable failure.
        """
        if (not isinstance(error_code, str) or
                re.fullmatch(r"[a-z][a-z0-9_.-]{0,63}", error_code) is None or
                failure_category is not FailureCategory.RESOURCE_MISMATCH or
                not isinstance(evidence_sha256, str) or
                re.fullmatch(r"[0-9a-f]{64}", evidence_sha256) is None):
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "precreate_retry_failure_invalid")
        if not self.verify_event_chain():
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "event_chain_invalid")
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT a.project_id,a.job_id,a.approval_id,a.attempt_number,
                a.attempt_sha256,a.plan_sha256,a.state,a.create_claimed,a.pod_id,
                a.exposure_micro_usd,a.billing_complete,p.document,s.scope_sha256,
                s.policy_sha256 FROM execution_attempts a
                JOIN execution_plans p ON p.plan_sha256=a.plan_sha256
                JOIN execution_approvals s ON s.project_id=a.project_id
                  AND s.approval_id=a.approval_id
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        if plan is None:
            try:
                stored_plan = decode_document(bytes(row["document"]),
                                              expected_kind="execution_plan")
                retry = stored_plan.get("retry")
                max_attempts = retry.get("max_attempts") if isinstance(retry, dict) else None
                max_precreate = retry.get("max_precreate_retries", 0) if isinstance(retry, dict) else None
                codes = retry.get("precreate_retryable_error_codes", []) if isinstance(retry, dict) else None
            except (ContractError, TypeError, ValueError, AttributeError):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "precreate_retry_plan_malformed") from None
            approval_scope_sha256 = row["scope_sha256"]
        else:
            if (not isinstance(plan, ExecutionPlan) or
                    plan.job_id != row["job_id"] or
                    plan.project.project_id != row["project_id"] or
                    plan.approval.approval_id != row["approval_id"]):
                raise ExecutionError(FailureCategory.AUTHORIZATION,
                                     "precreate_retry_plan_scope_mismatch")
            max_attempts = plan.retry.max_attempts
            max_precreate = plan.retry.max_precreate_retries
            codes = list(plan.retry.precreate_retryable_error_codes)
            approval_scope_sha256 = sha256_bytes(encode_document("approval_scope", plan.approval))
        if (type(max_attempts) is not int or type(max_precreate) is not int or
                not isinstance(codes, (list, tuple)) or
                max_precreate < 1 or error_code not in codes or
                row["scope_sha256"] != approval_scope_sha256 or
                plan is not None and row["policy_sha256"] != plan.approval.project_policy_sha256):
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "precreate_retry_not_approved_by_plan")
        if plan is not None:
            plan_document = encode_document("execution_plan", plan)
            plan_hash = sha256_bytes(plan_document)
        else:
            plan_hash = row["plan_sha256"]
        retry_binding = _precreate_retry_binding(max_attempts, max_precreate, codes)
        payload = {
            "approval_id": row["approval_id"],
            "approval_scope_sha256": approval_scope_sha256,
            "attempt_number": row["attempt_number"],
            "attempt_sha256": row["attempt_sha256"],
            "error_code": error_code,
            "evidence_sha256": evidence_sha256,
            "failure_category": failure_category.value,
            "retry_policy_sha256": retry_binding,
        }
        now = self._now()
        with self._transaction() as db:
            current = db.execute("""SELECT state,create_claimed,pod_id,exposure_micro_usd,
                billing_complete,attempt_sha256,job_id,approval_id,attempt_number
                FROM execution_attempts WHERE attempt_id=? AND project_id=?""",
                (attempt_id, self.project_id)).fetchone()
            if (current is None or current["attempt_sha256"] != row["attempt_sha256"] or
                    current["job_id"] != row["job_id"] or
                    current["approval_id"] != row["approval_id"] or
                    current["attempt_number"] != row["attempt_number"] or
                    current["create_claimed"] != 0 or current["pod_id"] is not None or
                    current["state"] not in ("reserved", "cancelled") or
                    current["state"] == "cancelled" and
                    (current["exposure_micro_usd"] != 0 or current["billing_complete"] != 1)):
                raise ExecutionError(FailureCategory.AMBIGUOUS_OPERATION,
                                     "precreate_retry_attempt_not_safe")
            prior = db.execute("""SELECT sequence,payload FROM execution_events
                WHERE entity_type='attempt_retry' AND entity_id=? AND event_type='failure_recorded'
                ORDER BY sequence""", (attempt_id,)).fetchall()
            if prior:
                if len(prior) == 1 and strict_json_loads(bytes(prior[0]["payload"])) == payload:
                    return
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "precreate_retry_evidence_conflict")
            scope = db.execute("""SELECT scope_sha256 FROM execution_approvals
                WHERE project_id=? AND approval_id=?""",
                (row["project_id"], row["approval_id"])).fetchone()
            if scope is None or scope["scope_sha256"] != approval_scope_sha256:
                raise ExecutionError(FailureCategory.AUTHORIZATION,
                                     "precreate_retry_approval_changed")
            if plan is not None:
                db.execute("""INSERT OR IGNORE INTO execution_plans(
                    plan_sha256,project_id,job_id,document) VALUES (?,?,?,?)""",
                    (plan_hash, row["project_id"], row["job_id"], plan_document))
                stored = db.execute("SELECT document FROM execution_plans WHERE plan_sha256=?",
                                    (plan_hash,)).fetchone()
                if stored is None or bytes(stored["document"]) != plan_document:
                    raise ExecutionError(FailureCategory.INTERNAL, "plan_digest_collision")
            self._append_event(db, "attempt_retry", attempt_id, "failure_recorded", now, payload)

    def record_source_corrected_failure(
        self, attempt_id: str, plan: ExecutionPlan, evidence_sha256: str,
    ) -> None:
        """Record one terminal workload failure before a source-corrected retry.

        The consumer supplies a digest of its reviewed evidence that the failed
        attempt produced no accepted scientific result and that the retry uses a
        corrected source. The store independently checks the source change,
        approval identity, failed workload stages, and confirmed termination.
        """
        if (not isinstance(plan, ExecutionPlan) or
                plan.retry.max_source_corrected_retries < 1 or
                not isinstance(evidence_sha256, str) or
                re.fullmatch(r"[0-9a-f]{64}", evidence_sha256) is None):
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "source_corrected_retry_proof_invalid")
        self.verify_attempt_lifecycle_projection(attempt_id)
        stage_events = self.get_stage_events(attempt_id)
        failure_category = _source_corrected_failure_category(stage_events)
        if failure_category is None:
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "source_corrected_retry_workload_not_eligible")
        scope_bytes = encode_document("approval_scope", plan.approval)
        policy_bytes = encode_document("project_policy", plan.project)
        scope_sha256 = sha256_bytes(scope_bytes)
        policy_sha256 = sha256_bytes(policy_bytes)
        retry_sha256 = _source_corrected_retry_binding(plan)
        now = self._now()
        with self._transaction() as db:
            row = db.execute("""SELECT a.project_id,a.job_id,a.approval_id,a.attempt_number,
                a.attempt_sha256,a.plan_sha256,a.state,a.create_claimed,a.pod_id,
                a.terminated_epoch,p.document,s.scope_sha256,s.policy_sha256
                FROM execution_attempts a
                JOIN execution_plans p ON p.plan_sha256=a.plan_sha256
                JOIN execution_approvals s ON s.project_id=a.project_id
                  AND s.approval_id=a.approval_id
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
            if row is None:
                raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
            try:
                prior_plan = decode_document(bytes(row["document"]),
                                             expected_kind="execution_plan")
                prior_source = prior_plan["source_sha256"]
            except (ContractError, KeyError, TypeError, ValueError):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "retry_source_binding_malformed") from None
            if (row["project_id"] != plan.project.project_id or
                    row["job_id"] != plan.job_id or
                    row["approval_id"] != plan.approval.approval_id or
                    row["scope_sha256"] != scope_sha256 or
                    row["policy_sha256"] != policy_sha256 or
                    row["state"] != "terminated" or row["create_claimed"] != 1 or
                    row["pod_id"] is None or row["terminated_epoch"] is None or
                    prior_source == plan.source_sha256 or
                    not _source_corrected_retry_policy_compatible(prior_plan, plan) or
                    not _source_corrected_transfer_compatible(prior_plan, plan)):
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "source_corrected_retry_scope_mismatch")
            payload = {
                "approval_id": row["approval_id"],
                "approval_scope_sha256": scope_sha256,
                "attempt_number": row["attempt_number"],
                "attempt_sha256": row["attempt_sha256"],
                "error_code": "source_corrected_workload_failure",
                "evidence_sha256": evidence_sha256,
                "failure_category": failure_category.value,
                "prior_source_sha256": prior_source,
                "retry_source_sha256": plan.source_sha256,
                "prior_transfer_manifest_sha256":
                    _source_corrected_transfer_sha256(prior_plan),
                "retry_transfer_manifest_sha256":
                    _source_corrected_transfer_sha256(plan),
                "retry_policy_sha256": retry_sha256,
            }
            existing = db.execute("""SELECT payload FROM execution_events
                WHERE entity_type='attempt_retry' AND entity_id=?
                  AND event_type='source_corrected_failure_recorded'
                ORDER BY sequence""", (attempt_id,)).fetchall()
            if existing:
                if (len(existing) == 1 and
                        strict_json_loads(bytes(existing[0]["payload"])) == payload):
                    return
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "source_corrected_retry_evidence_conflict")
            count = db.execute("""SELECT COUNT(*) FROM execution_events e
                JOIN execution_attempts a ON a.attempt_id=e.entity_id
                WHERE e.entity_type='attempt_retry' AND
                  e.event_type='source_corrected_failure_recorded' AND
                  a.project_id=? AND a.job_id=?""",
                (plan.project.project_id, plan.job_id)).fetchone()[0]
            if count >= plan.retry.max_source_corrected_retries:
                raise ExecutionError(FailureCategory.CONFIGURATION,
                                     "source_corrected_retry_limit_exceeded")
            current = db.execute("""SELECT attempt_sha256,state,create_claimed,pod_id,
                terminated_epoch FROM execution_attempts
                WHERE attempt_id=? AND project_id=?""",
                (attempt_id, self.project_id)).fetchone()
            if (current is None or current["attempt_sha256"] != row["attempt_sha256"] or
                    current["state"] != "terminated" or current["create_claimed"] != 1 or
                    current["pod_id"] != row["pod_id"] or
                    current["terminated_epoch"] != row["terminated_epoch"]):
                raise ExecutionError(FailureCategory.AMBIGUOUS_OPERATION,
                                     "source_corrected_retry_attempt_changed")
            self._append_event(db, "attempt_retry", attempt_id,
                               "source_corrected_failure_recorded", now, payload)

    def record_billing_observation(self, observation: BillingObservation) -> None:
        if not isinstance(observation, BillingObservation):
            raise ContractError("observation must be a BillingObservation")
        document = encode_document("billing_observation", observation)
        now = self._now()
        with self._transaction() as db:
            attempt = db.execute("""SELECT project_id,approval_id,pod_id,billing_complete,
                initial_exposure_micro_usd,exposure_micro_usd FROM execution_attempts
                WHERE attempt_id=?""", (observation.attempt_id,)).fetchone()
            if (attempt is None or attempt["project_id"] != observation.project_id or
                    attempt["pod_id"] != observation.provider_pod_id):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "billing_attempt_identity_mismatch")
            existing = db.execute("SELECT document FROM execution_billing WHERE observation_id=?",
                                  (observation.observation_id,)).fetchone()
            if existing is not None:
                if bytes(existing["document"]) == document:
                    return
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "billing_observation_conflict")
            if observation.amount_micro_usd > SQLITE_MAX_INTEGER:
                raise ExecutionError(FailureCategory.CONFIGURATION, "billing_amount_out_of_range")
            for field in ("period_start_epoch", "period_end_epoch", "observed_epoch"):
                self._ensure_sqlite_int(getattr(observation, field), f"billing_{field}")
            if observation.supersedes_observation_id is not None:
                previous = db.execute("""SELECT attempt_id,project_id,provider_pod_id,
                    period_start_epoch,period_end_epoch FROM execution_billing
                    WHERE observation_id=?""", (observation.supersedes_observation_id,)).fetchone()
                already_replaced = db.execute("""SELECT 1 FROM execution_billing
                    WHERE supersedes_observation_id=?""",
                    (observation.supersedes_observation_id,)).fetchone()
                if (previous is None or already_replaced or previous["attempt_id"] != observation.attempt_id or
                        previous["project_id"] != observation.project_id or
                        previous["provider_pod_id"] != observation.provider_pod_id or
                        previous["period_start_epoch"] != observation.period_start_epoch or
                        previous["period_end_epoch"] != observation.period_end_epoch):
                    raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                         "billing_adjustment_identity_mismatch")
            else:
                overlapping = db.execute("""SELECT 1 FROM execution_billing b
                    WHERE b.attempt_id=? AND NOT EXISTS (
                      SELECT 1 FROM execution_billing s WHERE s.supersedes_observation_id=b.observation_id)
                      AND ? < b.period_end_epoch AND b.period_start_epoch < ? LIMIT 1""",
                    (observation.attempt_id, observation.period_start_epoch,
                     observation.period_end_epoch)).fetchone()
                if overlapping:
                    raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                         "billing_period_overlap")
            try:
                db.execute("""INSERT INTO execution_billing(observation_id,attempt_id,project_id,
                    provider_pod_id,amount_micro_usd,period_start_epoch,period_end_epoch,
                    observed_epoch,evidence_sha256,supersedes_observation_id,document)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
                    (observation.observation_id, observation.attempt_id, observation.project_id,
                     observation.provider_pod_id, observation.amount_micro_usd,
                     observation.period_start_epoch, observation.period_end_epoch,
                     observation.observed_epoch, observation.evidence_sha256,
                     observation.supersedes_observation_id, document))
            except sqlite3.IntegrityError:
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "billing_observation_conflict") from None
            resumed_exposure = (attempt["initial_exposure_micro_usd"]
                                if attempt["billing_complete"] else attempt["exposure_micro_usd"])
            db.execute("""UPDATE execution_attempts SET billing_complete=0,
                billing_complete_evidence_sha256=NULL,billing_complete_covered_start_epoch=NULL,
                billing_complete_covered_end_epoch=NULL,exposure_micro_usd=? WHERE attempt_id=?""",
                (resumed_exposure, observation.attempt_id))
            self._append_event(db, "billing", observation.observation_id, "observed", now,
                               {"attempt_id": observation.attempt_id,
                                "provider_pod_id": observation.provider_pod_id,
                                "amount_micro_usd": observation.amount_micro_usd,
                                "evidence_sha256": observation.evidence_sha256,
                                "supersedes_observation_id": observation.supersedes_observation_id})

    def mark_billing_complete(self, attempt_id: str, evidence_sha256: str,
                              covered_start_epoch: int, covered_end_epoch: int) -> None:
        if not isinstance(evidence_sha256, str) or re.fullmatch(r"[0-9a-f]{64}", evidence_sha256) is None:
            raise ValueError("A SHA-256 billing evidence digest is required")
        if (type(covered_start_epoch) is not int or type(covered_end_epoch) is not int or
                covered_start_epoch < 0 or covered_end_epoch < covered_start_epoch or
                covered_end_epoch > SQLITE_MAX_INTEGER):
            raise ValueError("A valid billing coverage interval is required")
        now = self._now()
        with self._transaction() as db:
            row = db.execute("""SELECT state,billing_complete,billing_complete_evidence_sha256,
                billing_complete_covered_start_epoch,billing_complete_covered_end_epoch,
                create_claimed_epoch,terminated_epoch
                FROM execution_attempts WHERE attempt_id=?""",
                             (attempt_id,)).fetchone()
            if row is None or row["state"] != "terminated":
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "attempt_not_terminated_for_billing")
            if (row["create_claimed_epoch"] is None or row["terminated_epoch"] is None or
                    covered_start_epoch > row["create_claimed_epoch"] or
                    covered_end_epoch < row["terminated_epoch"]):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "billing_coverage_incomplete")
            observed_period = db.execute("""SELECT MIN(period_start_epoch),MAX(period_end_epoch)
                FROM execution_billing WHERE attempt_id=?""", (attempt_id,)).fetchone()
            if (observed_period[0] is not None and
                    (covered_start_epoch > observed_period[0] or
                     covered_end_epoch < observed_period[1])):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "billing_coverage_incomplete")
            if row["billing_complete"] == 1:
                if (row["billing_complete_evidence_sha256"] != evidence_sha256 or
                        row["billing_complete_covered_start_epoch"] != covered_start_epoch or
                        row["billing_complete_covered_end_epoch"] != covered_end_epoch):
                    raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                         "billing_completion_evidence_changed")
                return
            db.execute("""UPDATE execution_attempts SET billing_complete=1,
                exposure_micro_usd=0,billing_complete_evidence_sha256=?,
                billing_complete_covered_start_epoch=?,billing_complete_covered_end_epoch=?
                WHERE attempt_id=?""",
                (evidence_sha256, covered_start_epoch, covered_end_epoch, attempt_id))
            self._append_event(db, "attempt", attempt_id, "billing_marked_complete", now,
                               {"evidence_sha256": evidence_sha256,
                                "covered_start_epoch": covered_start_epoch,
                                "covered_end_epoch": covered_end_epoch})

    def accounting_snapshot(self, project_id: str, approval_id: str) -> AccountingSnapshot:
        if project_id != self.project_id:
            raise ExecutionError(FailureCategory.AUTHORIZATION, "store_identity_mismatch")
        with closing(self._connect()) as db:
            db.execute("BEGIN")
            try:
                scope = db.execute("""SELECT max_total_micro_usd,max_hourly_micro_usd
                    FROM execution_approvals WHERE project_id=? AND approval_id=?""",
                    (project_id, approval_id)).fetchone()
                if scope is None:
                    raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_approval_scope")
                bills = db.execute("""SELECT b.amount_micro_usd FROM execution_billing b
                    JOIN execution_attempts a ON a.attempt_id=b.attempt_id
                    WHERE a.project_id=? AND a.approval_id=? AND NOT EXISTS (
                        SELECT 1 FROM execution_billing s
                        WHERE s.supersedes_observation_id=b.observation_id)""",
                    (project_id, approval_id)).fetchall()
                exposures = db.execute("""SELECT exposure_micro_usd FROM execution_attempts
                    WHERE project_id=? AND approval_id=?""", (project_id, approval_id)).fetchall()
                active = db.execute(f"""SELECT hourly_micro_usd FROM execution_attempts
                    WHERE project_id=? AND approval_id=? AND state IN {_ACTIVE_SQL}""",
                    (project_id, approval_id)).fetchall()
                db.commit()
            except BaseException:
                db.rollback()
                raise
        billed = self._sum([row["amount_micro_usd"] for row in bills])
        reserved = self._sum([row["exposure_micro_usd"] for row in exposures])
        committed = self._sum([billed, reserved])
        active_hourly = self._sum([row["hourly_micro_usd"] for row in active])
        return AccountingSnapshot(
            project_id, approval_id, scope["max_total_micro_usd"],
            scope["max_hourly_micro_usd"], billed, reserved, committed,
            max(0, scope["max_total_micro_usd"] - committed), len(active), active_hourly)

    def get_attempt(self, attempt_id: str) -> dict[str, Any]:
        with closing(self._connect()) as db:
            row = db.execute("""SELECT attempt_id,project_id,job_id,approval_id,attempt_number,
                attempt_sha256,pod_name,pod_id,state,create_claimed,hourly_micro_usd,
                initial_exposure_micro_usd,exposure_micro_usd,billing_complete,
                billing_complete_evidence_sha256,billing_complete_covered_start_epoch,
                billing_complete_covered_end_epoch,create_claimed_epoch,terminated_epoch,
                created_epoch,deadline_epoch
                FROM execution_attempts WHERE attempt_id=? AND project_id=?""",
                             (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        return dict(row)

    def verify_admission_group_binding(self, group: AdmissionGroupScope,
                                       approval_id: str) -> bool:
        """Require an immutable group and child mapping before parallel dispatch."""
        if not isinstance(group, AdmissionGroupScope):
            raise ContractError("group must be an AdmissionGroupScope")
        if self._schema_version < STORE_SCHEMA_VERSION:
            raise ExecutionError(FailureCategory.CONFIGURATION,
                                 "parallel_schema_migration_required")
        if (group.project_id != self.project_id or
                group.controller_host != self.controller_host or
                approval_id not in group.child_approval_ids):
            raise ExecutionError(FailureCategory.AUTHORIZATION,
                                 "admission_group_scope_mismatch")
        expected = encode_document("admission_group_scope", group)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT g.* FROM execution_admission_groups g
                JOIN execution_admission_children c
                  ON c.project_id=g.project_id AND c.group_id=g.group_id
                WHERE g.project_id=? AND g.group_id=? AND c.approval_id=?""",
                (self.project_id, group.group_id, approval_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.AUTHORIZATION,
                                 "admission_group_child_not_reserved")
        stored = _admission_group_from_row(row)
        self._admission_group_deadline(row, self._now())
        if (row["scope_sha256"] != sha256_bytes(expected) or
                bytes(row["document"]) != expected or stored != group):
            raise ExecutionError(FailureCategory.AUTHORIZATION,
                                 "admission_group_scope_changed")
        return True

    def admission_group_peer_attempts(self, attempt_id: str) -> tuple[dict[str, Any], ...]:
        """Return verified sibling attempts sharing this attempt's parent scope.

        The create preflight uses this exact set to distinguish another
        concurrently admitted child Pod from an unknown project resource. An
        ungrouped serial attempt has no peers.
        """
        self.verify_attempt_lifecycle_projection(attempt_id)
        if self._schema_version < STORE_SCHEMA_VERSION:
            return ()
        with closing(self._connect()) as db:
            current = db.execute("""SELECT a.project_id,a.approval_id,g.*
                FROM execution_attempts a
                JOIN execution_admission_children c
                  ON c.project_id=a.project_id AND c.approval_id=a.approval_id
                JOIN execution_admission_groups g
                  ON g.project_id=c.project_id AND g.group_id=c.group_id
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
            if current is None:
                return ()
            group = _admission_group_from_row(current)
            if (group.project_id != self.project_id or
                    group.controller_host != self.controller_host or
                    current["approval_id"] not in group.child_approval_ids):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "admission_group_attempt_binding_invalid")
            self._admission_group_deadline(current, self._now())
            rows = db.execute("""SELECT a.attempt_id,a.approval_id,a.pod_name,a.pod_id,
                    a.state,a.create_claimed
                FROM execution_attempts a
                JOIN execution_admission_children c
                  ON c.project_id=a.project_id AND c.approval_id=a.approval_id
                WHERE c.project_id=? AND c.group_id=? AND a.attempt_id<>?
                ORDER BY a.created_epoch,a.attempt_id""",
                (self.project_id, group.group_id, attempt_id)).fetchall()
        peers = tuple(dict(row) for row in rows)
        for peer in peers:
            self.verify_attempt_lifecycle_projection(peer["attempt_id"])
        return peers

    def plan_sha256_for_attempt(self, attempt_id: str) -> str:
        """Return the verified immutable execution-plan digest for one attempt."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT a.plan_sha256,p.document FROM execution_attempts a
                JOIN execution_plans p ON p.plan_sha256=a.plan_sha256
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        if sha256_bytes(bytes(row["document"])) != row["plan_sha256"]:
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "execution_plan_digest_mismatch")
        return row["plan_sha256"]

    def verify_execution_plan(self, attempt_id: str, plan: ExecutionPlan) -> bool:
        """Require a supplied typed plan to match the attempt's immutable document."""
        if not isinstance(plan, ExecutionPlan):
            raise ContractError("plan must be an ExecutionPlan")
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT a.job_id,a.plan_sha256,p.document
                FROM execution_attempts a JOIN execution_plans p
                  ON p.plan_sha256=a.plan_sha256
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        try:
            stored = bytes(row["document"])
            if (sha256_bytes(stored) != row["plan_sha256"] or
                    not _execution_plan_matches_document(stored, plan) or
                    plan.job_id != row["job_id"] or plan.project.project_id != self.project_id):
                raise ContractError("supplied plan differs from the stored attempt")
        except (ContractError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "execution_plan_mismatch") from None
        return True

    def transfer_manifest_for_attempt(self, attempt_id: str) -> TransferManifest:
        """Recover the verified transfer manifest from the immutable attempt plan."""
        digest = self.plan_sha256_for_attempt(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT p.document FROM execution_attempts a
                JOIN execution_plans p ON p.plan_sha256=a.plan_sha256
                WHERE a.attempt_id=? AND a.project_id=? AND a.plan_sha256=?""",
                (attempt_id, self.project_id, digest)).fetchone()
        try:
            raw = bytes(row["document"])
            if sha256_bytes(raw) != digest:
                raise ContractError("stored plan digest differs")
            payload = decode_document(raw, expected_kind="execution_plan")
            transfers = payload["transfers"]
            return TransferManifest(tuple(ManifestFile(item["path"], item["sha256"],
                item["size_bytes"], TransferDirection(item["direction"]))
                for item in transfers["files"]), transfers["max_file_bytes"],
                transfers["max_total_bytes"])
        except (ContractError, KeyError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_transfer_manifest_mismatch") from None

    def attempt_runtime_seconds(self, attempt_id: str) -> int:
        """Return the immutable runtime allowance recorded for one attempt."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT attempt_sha256,attempt_document FROM execution_attempts
                WHERE attempt_id=? AND project_id=?""", (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        try:
            raw = bytes(row["attempt_document"])
            if sha256_bytes(raw) != row["attempt_sha256"]:
                raise ContractError("stored attempt document digest differs")
            payload = decode_document(raw, expected_kind="attempt_plan")
            value = payload.get("runtime_seconds")
            if type(value) is not int or value <= 0:
                raise ContractError("stored attempt runtime is malformed")
        except (ContractError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_runtime_mismatch") from None
        return value

    def selected_resource_for_attempt(self, attempt_id: str) -> tuple[ResourceProfile, str]:
        """Return the hash-bound resource profile and region selected for an attempt."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT a.project_id,a.hourly_micro_usd,a.attempt_sha256,
                    a.attempt_document,a.plan_sha256,p.document AS plan_document
                FROM execution_attempts a JOIN execution_plans p
                  ON p.plan_sha256=a.plan_sha256
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        try:
            attempt_bytes = bytes(row["attempt_document"])
            plan_bytes = bytes(row["plan_document"])
            if (sha256_bytes(attempt_bytes) != row["attempt_sha256"] or
                    sha256_bytes(plan_bytes) != row["plan_sha256"]):
                raise ContractError("stored attempt documents do not match their digests")
            attempt = decode_document(attempt_bytes, expected_kind="attempt_plan")
            plan = decode_document(plan_bytes, expected_kind="execution_plan")
            selected = attempt.get("selected_resource")
            required = {
                "kind", "resource_id", "hourly_micro_usd", "region_ids", "image_digest",
                "disk_gb", "cpu_count", "memory_gb", "gpu_count", "gpu_memory_gb",
                "minimum_cuda",
            }
            if not isinstance(selected, dict) or set(selected) != required:
                raise ContractError("selected resource profile is malformed")
            profile = ResourceProfile(
                kind=ResourceKind(selected["kind"]),
                resource_id=selected["resource_id"],
                hourly_micro_usd=selected["hourly_micro_usd"],
                region_ids=tuple(selected["region_ids"]),
                image_digest=selected["image_digest"],
                disk_gb=selected["disk_gb"],
                cpu_count=selected["cpu_count"],
                memory_gb=selected["memory_gb"],
                gpu_count=selected["gpu_count"],
                gpu_memory_gb=selected["gpu_memory_gb"],
                minimum_cuda=selected["minimum_cuda"],
            )
            options = plan.get("resource_options")
            region = attempt.get("selected_region")
            project = plan.get("project")
            if (not isinstance(project, dict) or project.get("project_id") != self.project_id or
                    not isinstance(options, list) or selected not in options or
                    not isinstance(region, str) or region not in profile.region_ids or
                    profile.hourly_micro_usd != row["hourly_micro_usd"]):
                raise ContractError("selected resource is not bound to the stored plan")
        except (ContractError, KeyError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_resource_profile_mismatch") from None
        return profile, region

    def provisioning_for_attempt(self, attempt_id: str) -> PodProvisioningSpec:
        """Reconstruct the immutable, non-secret provider settings for an attempt."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT a.project_id,a.plan_sha256,p.document AS plan_document
                FROM execution_attempts a JOIN execution_plans p
                  ON p.plan_sha256=a.plan_sha256
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        try:
            raw = bytes(row["plan_document"])
            if sha256_bytes(raw) != row["plan_sha256"]:
                raise ContractError("stored execution plan does not match its digest")
            payload = decode_document(raw, expected_kind="execution_plan")
            project = payload.get("project")
            value = payload.get("provisioning")
            required = {"image_ref", "ports", "cloud_type", "start_ssh",
                        "start_jupyter", "schema_version"}
            if (not isinstance(project, dict) or project.get("project_id") != self.project_id or
                    not isinstance(value, dict) or set(value) != required):
                raise ContractError("stored provisioning profile is malformed")
            return PodProvisioningSpec(
                image_ref=value["image_ref"], ports=tuple(value["ports"]),
                cloud_type=value["cloud_type"], start_ssh=value["start_ssh"],
                start_jupyter=value["start_jupyter"],
                schema_version=value["schema_version"])
        except (ContractError, KeyError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_provisioning_mismatch") from None

    def create_request_for_attempt(self, attempt_id: str) -> dict[str, Any]:
        """Rebuild and verify the exact canonical provider request after restart."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT attempt_sha256,attempt_document,pod_name
                FROM execution_attempts WHERE attempt_id=? AND project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        try:
            raw = bytes(row["attempt_document"])
            if sha256_bytes(raw) != row["attempt_sha256"]:
                raise ContractError("stored attempt does not match its digest")
            attempt = decode_document(raw, expected_kind="attempt_plan")
            resource, region = self.selected_resource_for_attempt(attempt_id)
            provisioning = self.provisioning_for_attempt(attempt_id)
            request = build_pod_create_request(
                provisioning, resource, region, row["pod_name"])
            if request_hash(request) != attempt.get("request_sha256"):
                raise ContractError("rebuilt create request differs from its stored digest")
            return request
        except (ContractError, KeyError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_request_mismatch") from None

    def selected_quote_for_attempt(self, attempt_id: str) -> QuoteObservation:
        """Reconstruct the immutable quote used to reserve this attempt."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT attempt_sha256,attempt_document
                FROM execution_attempts WHERE attempt_id=? AND project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        try:
            raw = bytes(row["attempt_document"])
            if sha256_bytes(raw) != row["attempt_sha256"]:
                raise ContractError("stored attempt does not match its digest")
            attempt = decode_document(raw, expected_kind="attempt_plan")
            quote = _quote_from_payload(attempt.get("selected_quote"))
            encoded = encode_document("quote_observation", quote)
            if sha256_bytes(encoded) != attempt.get("quote_sha256"):
                raise ContractError("stored quote does not match its digest")
            profile, region = self.selected_resource_for_attempt(attempt_id)
            units = profile.cpu_count if profile.kind is ResourceKind.CPU else profile.gpu_count
            required_memory = profile.memory_gb if profile.kind is ResourceKind.CPU else profile.gpu_memory_gb
            if (quote.kind is not profile.kind or quote.resource_id != profile.resource_id or
                    quote.requested_units != units or quote.total_hourly_micro_usd != profile.hourly_micro_usd or
                    not quote.catalog_available or quote.memory_gb < required_memory or
                    quote.minimum_cuda != profile.minimum_cuda or
                    region not in quote.region_ids or quote.observed_epoch > attempt["created_epoch"]):
                raise ContractError("stored quote differs from the selected resource")
            return quote
        except (ContractError, KeyError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_quote_mismatch") from None

    def record_create_preflight_checked(
        self,
        attempt_id: str,
        quote: QuoteObservation,
        ssh_key_fingerprint: str,
        supervisor_attempt_sha256: str,
    ) -> None:
        """Durably record safe preflight evidence before consuming the create claim."""
        if not isinstance(quote, QuoteObservation):
            raise ContractError("quote must be a QuoteObservation")
        if (not isinstance(ssh_key_fingerprint, str) or
                re.fullmatch(r"[0-9a-f]{64}", ssh_key_fingerprint) is None):
            raise ContractError("SSH key fingerprint is malformed")
        if (not isinstance(supervisor_attempt_sha256, str) or
                re.fullmatch(r"[0-9a-f]{64}", supervisor_attempt_sha256) is None):
            raise ContractError("supervisor attempt digest is malformed")
        attempt = self.get_attempt(attempt_id)
        if attempt["state"] != "reserved" or attempt["create_claimed"]:
            raise ExecutionError(FailureCategory.AMBIGUOUS_OPERATION, "create_claim_unavailable")
        profile, region = self.selected_resource_for_attempt(attempt_id)
        units = profile.cpu_count if profile.kind is ResourceKind.CPU else profile.gpu_count
        required_memory = profile.memory_gb if profile.kind is ResourceKind.CPU else profile.gpu_memory_gb
        if (quote.kind is not profile.kind or quote.resource_id != profile.resource_id or
                quote.requested_units != units or quote.total_hourly_micro_usd != profile.hourly_micro_usd or
                not quote.catalog_available or quote.memory_gb < required_memory or
                quote.minimum_cuda != profile.minimum_cuda or
                region not in quote.region_ids):
            raise ExecutionError(FailureCategory.RESOURCE_MISMATCH, "preflight_quote_mismatch")
        request = self.create_request_for_attempt(attempt_id)
        request_sha256 = request_hash(request)
        if supervisor_attempt_sha256 != attempt["attempt_sha256"]:
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "supervisor_attempt_mismatch")
        now = self._now()
        if quote.observed_epoch > now:
            raise ExecutionError(FailureCategory.RESOURCE_MISMATCH, "preflight_quote_from_future")
        quote_document = encode_document("quote_observation", quote)
        payload = {
            "attempt_sha256": attempt["attempt_sha256"],
            "quote_document": strict_json_loads(quote_document),
            "quote_sha256": sha256_bytes(quote_document),
            "request_sha256": request_sha256,
            "selected_region": region,
            "ssh_key_fingerprint": ssh_key_fingerprint,
            "supervisor_attempt_sha256": supervisor_attempt_sha256,
        }
        with self._transaction() as db:
            row = db.execute("""SELECT state,create_claimed,attempt_sha256
                FROM execution_attempts WHERE attempt_id=? AND project_id=?""",
                (attempt_id, self.project_id)).fetchone()
            if (row is None or row["state"] != "reserved" or row["create_claimed"] or
                    row["attempt_sha256"] != attempt["attempt_sha256"]):
                raise ExecutionError(FailureCategory.AMBIGUOUS_OPERATION,
                                     "create_claim_unavailable")
            self._append_event(db, "attempt", attempt_id, "create_preflight_checked", now, payload)

    def project_policy_for_attempt(self, attempt_id: str) -> ProjectPolicy:
        """Reconstruct the approved project policy bound to one stored attempt."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT a.project_id,a.plan_sha256,p.document AS plan_document,
                    s.document AS approval_document,s.scope_sha256,s.policy_sha256
                FROM execution_attempts a
                JOIN execution_plans p ON p.plan_sha256=a.plan_sha256
                JOIN execution_approvals s
                  ON s.project_id=a.project_id AND s.approval_id=a.approval_id
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        try:
            plan_bytes = bytes(row["plan_document"])
            approval_bytes = bytes(row["approval_document"])
            if (sha256_bytes(plan_bytes) != row["plan_sha256"] or
                    sha256_bytes(approval_bytes) != row["scope_sha256"]):
                raise ContractError("stored execution documents do not match their digests")
            plan_payload = decode_document(plan_bytes, expected_kind="execution_plan")
            approval_payload = decode_document(approval_bytes, expected_kind="approval_scope")
            project_payload = plan_payload.get("project")
            policy = _project_policy_from_payload(project_payload)
            if (_project_policy_digest(project_payload, policy) != row["policy_sha256"] or
                    approval_payload.get("project_policy_sha256") != row["policy_sha256"] or
                    approval_payload.get("project_id") != row["project_id"] or
                    plan_payload.get("approval") != approval_payload):
                raise ContractError("stored project policy is not bound to its approval")
        except (ContractError, KeyError, TypeError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "project_policy_malformed") from None
        if (policy.project_id != row["project_id"] or
                self.controller_host not in policy.controller_hosts or
                approval_payload.get("controller_host") != self.controller_host):
            raise ExecutionError(FailureCategory.AUTHORIZATION, "controller_host_not_approved")
        return policy

    def project_policy_sha256_for_attempt(self, attempt_id: str) -> str:
        """Return the approved policy digest without re-encoding legacy policy data."""
        self.project_policy_for_attempt(attempt_id)
        with closing(self._connect()) as db:
            row = db.execute("""SELECT a.attempt_sha256,a.attempt_document,s.policy_sha256
                FROM execution_attempts a JOIN execution_approvals s
                  ON s.project_id=a.project_id AND s.approval_id=a.approval_id
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        try:
            raw = bytes(row["attempt_document"])
            if sha256_bytes(raw) != row["attempt_sha256"]:
                raise ContractError("stored attempt digest differs")
            payload = decode_document(raw, expected_kind="attempt_plan")
            digest = payload.get("policy_sha256")
            if digest != row["policy_sha256"]:
                raise ContractError("stored attempt policy differs from its approval")
        except (ContractError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_policy_digest_malformed") from None
        if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "project_policy_digest_malformed")
        return digest

    def verify_attempt_lifecycle_projection(self, attempt_id: str) -> bool:
        """Check mutable lifecycle state against the authenticated event history.

        Recovery and cleanup code should call this before using a stored Pod ID.
        It detects accidental edits to mutable attempt state and identity without
        treating a caller-supplied ledger row as sufficient provider authority.
        """
        with closing(self._connect()) as db:
            db.execute("BEGIN")
            row = db.execute("""SELECT a.*,p.document AS plan_document
                FROM execution_attempts a JOIN execution_plans p
                  ON p.plan_sha256=a.plan_sha256
                WHERE a.attempt_id=? AND a.project_id=?""",
                (attempt_id, self.project_id)).fetchone()
            event_rows = db.execute(
                "SELECT * FROM execution_events ORDER BY sequence").fetchall()
            db.commit()
        if row is None:
            raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
        self._verify_event_rows(event_rows)
        if (sha256_bytes(bytes(row["attempt_document"])) != row["attempt_sha256"] or
                sha256_bytes(bytes(row["plan_document"])) != row["plan_sha256"]):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_projection_mismatch")

        attempt_events = [event for event in event_rows
                          if event["entity_type"] == "attempt" and
                          event["entity_id"] == attempt_id]
        try:
            attempt_payload = decode_document(bytes(row["attempt_document"]),
                                              expected_kind="attempt_plan")
        except ContractError:
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_projection_mismatch") from None
        expected_state = None
        expected_claimed = 0
        expected_claimed_epoch = None
        expected_pod_id = None
        expected_terminated_epoch = None

        def mismatch():
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "attempt_projection_mismatch")

        for index, event in enumerate(attempt_events):
            try:
                payload = strict_json_loads(bytes(event["payload"]))
            except (TypeError, ValueError):
                mismatch()
            if not isinstance(payload, dict):
                mismatch()
            event_type = event["event_type"]
            if event_type == "reserved":
                if index != 0 or expected_state is not None:
                    mismatch()
                if (payload.get("project_id") != row["project_id"] or
                        payload.get("job_id") != row["job_id"] or
                        payload.get("approval_id") != row["approval_id"] or
                        payload.get("plan_sha256") != row["plan_sha256"] or
                        payload.get("attempt_sha256") != row["attempt_sha256"] or
                        payload.get("pod_name") != row["pod_name"] or
                        payload.get("exposure_micro_usd") != row["initial_exposure_micro_usd"] or
                        payload.get("hourly_micro_usd") != row["hourly_micro_usd"]):
                    mismatch()
                expected_state = "reserved"
            elif event_type == "create_preflight_checked":
                if expected_state != "reserved" or expected_claimed:
                    mismatch()
                required = {
                    "attempt_sha256", "quote_document", "quote_sha256", "request_sha256",
                    "selected_region", "ssh_key_fingerprint", "supervisor_attempt_sha256",
                }
                try:
                    quote_envelope = payload.get("quote_document")
                    quote = _quote_from_payload(decode_document(
                        canonical_json_bytes(quote_envelope), expected_kind="quote_observation"))
                    quote_digest = sha256_bytes(encode_document("quote_observation", quote))
                    selected = attempt_payload.get("selected_resource")
                    kind = ResourceKind(selected.get("kind")) if isinstance(selected, dict) else None
                    units = (selected.get("cpu_count") if kind is ResourceKind.CPU else
                             selected.get("gpu_count")) if isinstance(selected, dict) else None
                    memory = (selected.get("memory_gb") if kind is ResourceKind.CPU else
                              selected.get("gpu_memory_gb")) if isinstance(selected, dict) else None
                    region = attempt_payload.get("selected_region")
                except (ContractError, TypeError, ValueError, AttributeError):
                    mismatch()
                if (set(payload) != required or payload.get("attempt_sha256") != row["attempt_sha256"] or
                        payload.get("supervisor_attempt_sha256") != row["attempt_sha256"] or
                        payload.get("request_sha256") != attempt_payload.get("request_sha256") or
                        payload.get("selected_region") != region or
                        not isinstance(payload.get("ssh_key_fingerprint"), str) or
                        re.fullmatch(r"[0-9a-f]{64}", payload["ssh_key_fingerprint"]) is None or
                        payload.get("quote_sha256") != quote_digest or
                        quote.kind is not kind or quote.resource_id != selected.get("resource_id") or
                        quote.requested_units != units or not quote.catalog_available or
                        quote.total_hourly_micro_usd != selected.get("hourly_micro_usd") or
                        type(memory) is not int or quote.memory_gb < memory or
                        quote.minimum_cuda != selected.get("minimum_cuda") or
                        not isinstance(region, str) or region not in quote.region_ids or
                        type(event["created_epoch"]) is not int or
                        quote.observed_epoch > event["created_epoch"]):
                    mismatch()
            elif event_type == "create_claimed":
                if expected_state != "reserved" or expected_claimed:
                    mismatch()
                expected_state = "create_claimed"
                expected_claimed = 1
                expected_claimed_epoch = event["created_epoch"]
            elif event_type == "reconciliation_required":
                if not expected_claimed or expected_state not in (
                        "create_claimed", "active", "stopping", "reconciliation_required"):
                    mismatch()
                expected_state = "reconciliation_required"
            elif event_type == "pod_bound":
                pod_id = payload.get("provider_pod_id")
                if (expected_state not in ("create_claimed", "reconciliation_required") or
                        expected_pod_id is not None or not isinstance(pod_id, str) or
                        payload.get("pod_name") != row["pod_name"]):
                    mismatch()
                expected_pod_id = pod_id
                expected_state = "active"
            elif event_type == "pod_reconciled_active":
                if (expected_state != "reconciliation_required" or expected_pod_id is None or
                        payload.get("provider_pod_id") != expected_pod_id or
                        payload.get("pod_name") != row["pod_name"]):
                    mismatch()
                expected_state = "active"
            elif event_type == "stop_requested":
                if expected_state != "active":
                    mismatch()
                expected_state = "stopping"
            elif event_type == "terminated":
                if (expected_state != "stopping" or expected_pod_id is None or
                        payload.get("provider_pod_id") != expected_pod_id):
                    mismatch()
                expected_state = "terminated"
                expected_terminated_epoch = event["created_epoch"]
            elif event_type == "termination_absence_confirmed":
                if (expected_state != "reconciliation_required" or expected_pod_id is None or
                        payload.get("provider_pod_id") != expected_pod_id):
                    mismatch()
                expected_state = "terminated"
                expected_terminated_epoch = event["created_epoch"]
            elif event_type == "create_absence_confirmed":
                if (expected_state != "reconciliation_required" or expected_pod_id is not None or
                        payload.get("provider_pod_id") is not None):
                    mismatch()
                expected_state = "cancelled"
            elif event_type == "cancelled_before_create":
                if expected_state != "reserved" or expected_claimed:
                    mismatch()
                expected_state = "cancelled"
            elif event_type == "billing_marked_complete":
                if expected_state != "terminated" or expected_pod_id is None:
                    mismatch()
            else:
                mismatch()

        if not attempt_events:
            mismatch()
        if (row["state"] != expected_state or row["create_claimed"] != expected_claimed or
                row["create_claimed_epoch"] != expected_claimed_epoch or
                row["pod_id"] != expected_pod_id or
                row["terminated_epoch"] != expected_terminated_epoch):
            mismatch()
        return True

    def append_stage_event(self, attempt_id: str, stage: str, status: StageStatus, *,
                           failure_category: FailureCategory | None = None,
                           error_code: str | None = None,
                           evidence_sha256: tuple[str, ...] = ()) -> StageEvent:
        """Append one redacted, typed stage observation to the durable hash chain."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        now = self._now()
        with self._transaction() as db:
            attempt = db.execute("SELECT job_id FROM execution_attempts WHERE attempt_id=? AND project_id=?",
                                 (attempt_id, self.project_id)).fetchone()
            if attempt is None:
                raise ExecutionError(FailureCategory.CONFIGURATION, "unknown_attempt")
            rows = db.execute("SELECT payload FROM execution_events WHERE entity_type='stage' "
                              "AND entity_id=? AND event_type='stage_event' ORDER BY sequence",
                              (attempt_id,)).fetchall()
            prior = []
            try:
                prior = [_stage_event_from_payload(strict_json_loads(bytes(row["payload"])))
                         for row in rows]
            except (ContractError, TypeError, ValueError):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "stage_event_projection_mismatch") from None
            if [event.sequence for event in prior] != list(range(1, len(prior) + 1)):
                raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                     "stage_event_projection_mismatch")
            event = StageEvent(
                event_id=uuid.uuid4().hex, job_id=attempt["job_id"],
                attempt_id=attempt_id, sequence=len(prior) + 1,
                occurred_epoch=now, stage=stage, status=status,
                failure_category=failure_category, error_code=error_code,
                evidence_sha256=evidence_sha256)
            document = encode_document("stage_event", event)
            payload = {"stage_event_sha256": sha256_bytes(document),
                       "stage_event_document": strict_json_loads(document)}
            self._append_event(db, "stage", attempt_id, "stage_event", now, payload)
            return event

    def get_stage_events(self, attempt_id: str) -> tuple[StageEvent, ...]:
        """Read hash-verified stage observations in their per-attempt order."""
        self.verify_attempt_lifecycle_projection(attempt_id)
        attempt = self.get_attempt(attempt_id)
        with closing(self._connect()) as db:
            rows = db.execute("SELECT created_epoch,payload FROM execution_events "
                              "WHERE entity_type='stage' AND entity_id=? "
                              "AND event_type='stage_event' ORDER BY sequence",
                              (attempt_id,)).fetchall()
        try:
            events = tuple(_stage_event_from_payload(strict_json_loads(bytes(row["payload"])))
                           for row in rows)
        except (ContractError, TypeError, ValueError):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "stage_event_projection_mismatch") from None
        if (any(event.job_id != attempt["job_id"] or event.attempt_id != attempt_id or
                event.occurred_epoch != row["created_epoch"]
                for event, row in zip(events, rows)) or
                [event.sequence for event in events] != list(range(1, len(events) + 1))):
            raise ExecutionError(FailureCategory.RECONCILIATION_REQUIRED,
                                 "stage_event_projection_mismatch")
        return events

    def events(self, *, after_sequence: int = 0, limit: int = 1000) -> tuple[dict[str, Any], ...]:
        if (type(after_sequence) is not int or after_sequence < 0 or
                after_sequence > SQLITE_MAX_INTEGER):
            raise ValueError("after_sequence must be a nonnegative integer")
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be between 1 and 1000")
        with closing(self._connect()) as db:
            rows = db.execute("""SELECT sequence,entity_type,entity_id,event_type,
                created_epoch,previous_sha256,payload,payload_sha256,event_sha256
                FROM execution_events WHERE sequence>? ORDER BY sequence LIMIT ?""",
                (after_sequence, limit)).fetchall()
        return tuple({
            "sequence": row["sequence"], "entity_type": row["entity_type"],
            "entity_id": row["entity_id"], "event_type": row["event_type"],
            "created_epoch": row["created_epoch"],
            "previous_sha256": row["previous_sha256"],
            "payload": strict_json_loads(bytes(row["payload"])),
            "payload_sha256": row["payload_sha256"],
            "event_sha256": row["event_sha256"],
        } for row in rows)

    @staticmethod
    def _verify_event_rows(rows: list[sqlite3.Row]) -> bool:
        previous = _ZERO_HASH
        for expected_sequence, row in enumerate(rows, start=1):
            payload = bytes(row["payload"])
            if sha256_bytes(payload) != row["payload_sha256"]:
                raise ExecutionError(FailureCategory.INTERNAL, "event_payload_hash_mismatch")
            if row["sequence"] != expected_sequence or row["previous_sha256"] != previous:
                raise ExecutionError(FailureCategory.INTERNAL, "event_chain_order_mismatch")
            material = {
                "sequence": row["sequence"], "entity_type": row["entity_type"],
                "entity_id": row["entity_id"], "event_type": row["event_type"],
                "created_epoch": row["created_epoch"],
                "previous_sha256": row["previous_sha256"],
                "payload_sha256": row["payload_sha256"],
            }
            computed = sha256_bytes(canonical_json_bytes(material))
            if computed != row["event_sha256"]:
                raise ExecutionError(FailureCategory.INTERNAL, "event_hash_mismatch")
            previous = row["event_sha256"]
        return True

    def verify_event_chain(self) -> bool:
        with closing(self._connect()) as db:
            rows = db.execute("SELECT * FROM execution_events ORDER BY sequence").fetchall()
        return self._verify_event_rows(rows)
