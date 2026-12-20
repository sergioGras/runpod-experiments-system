"""Explicit closeout of disposable local upload copies backed by a retained ZIP."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import stat
import tempfile
import zipfile

from runpod_experiments.contracts import TransferDirection, encode_document, sha256_bytes
from runpod_experiments.execution_store import ExecutionStore
from runpod_experiments.host_identity import supervisor_process_lock


def _ordinary_path(path: Path) -> None:
    for candidate in (path, *path.parents):
        info = candidate.lstat()
        if (stat.S_ISLNK(info.st_mode) or
                getattr(info, "st_file_attributes", 0) & 0x400):
            raise ValueError("staging path contains a link or reparse point")


def _verify_stream(stream, entry) -> None:
    digest = hashlib.sha256()
    size = 0
    while True:
        block = stream.read(1024 * 1024)
        if not block:
            break
        size += len(block)
        if size > entry.size_bytes:
            raise ValueError("staging file exceeds its manifest size")
        digest.update(block)
    if size != entry.size_bytes or digest.hexdigest() != entry.sha256:
        raise ValueError("staging file differs from its manifest")


def _write_receipt(path: Path, receipt: dict) -> None:
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", delete=False,
            prefix="staged-upload-reclaim-", suffix=".pending", dir=path.parent) as stream:
        temporary = Path(stream.name)
        json.dump(receipt, stream, sort_keys=True)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(path)


def reclaim_upload_staging(store: ExecutionStore, attempt_id: str, *,
                           attempts_root: Path, retained_archive: Path) -> dict:
    """Reclaim one terminal attempt's disposable ``upload`` directory.

    Call only after preserving required result evidence, with the consumer's
    controller lock held. ``attempts_root`` is the trusted private directory
    containing attempt directories. ``retained_archive`` is a canonical ZIP
    outside the attempt directory and must remain available for regeneration.
    No provider access is performed. A receipt permits resuming interrupted
    deletion of an already verified copy.
    """
    if not isinstance(store, ExecutionStore):
        raise TypeError("an execution store is required")
    if (not isinstance(attempt_id, str) or not attempt_id or
            Path(attempt_id).name != attempt_id or attempt_id in (".", "..")
            or "/" in attempt_id or "\\" in attempt_id or ":" in attempt_id):
        raise ValueError("invalid attempt directory name")
    root = Path(attempts_root).absolute()
    directory = root / attempt_id
    archive_path = Path(retained_archive).absolute()
    _ordinary_path(directory)
    _ordinary_path(archive_path)
    archive_path = archive_path.resolve(strict=True)
    if (directory.resolve(strict=True).parent != root.resolve(strict=True) or
            not archive_path.is_file() or archive_path.is_relative_to(directory.resolve(strict=True))):
        raise ValueError("invalid staging or retained archive location")
    upload = directory / "upload"
    receipt_path = directory / "staged-upload-reclaim.json"
    lock_root = directory / "staging-cleanup-lock"
    if lock_root.exists() or lock_root.is_symlink():
        _ordinary_path(lock_root)
    with supervisor_process_lock(lock_root):
        return _reclaim(store, attempt_id, archive_path, upload, receipt_path)


def _reclaim(store, attempt_id, archive_path, upload, receipt_path):
    manifest = store.transfer_manifest_for_attempt(attempt_id)
    attempt = store.get_attempt(attempt_id)
    if attempt["state"] not in ("terminated", "cancelled"):
        raise ValueError("attempt is not confirmed terminal")
    entries = {item.path: item for item in manifest.files
               if item.direction is TransferDirection.UPLOAD}
    if not entries:
        raise ValueError("attempt has no reviewed upload files")
    binding = {"attempt_id": attempt_id, "project_id": store.project_id,
               "plan_sha256": store.plan_sha256_for_attempt(attempt_id),
               "manifest_sha256": sha256_bytes(encode_document("transfer_manifest", manifest)),
               "retained_archive": str(archive_path), "file_count": len(entries),
               "reclaimable_bytes": sum(item.size_bytes for item in entries.values())}
    prior = None
    if receipt_path.exists() or receipt_path.is_symlink():
        _ordinary_path(receipt_path)
        prior = json.loads(receipt_path.read_text(encoding="utf-8"))
        if (any(prior.get(key) != value for key, value in binding.items()) or
                prior.get("status") not in ("verified", "reclaimed")):
            raise ValueError("staging receipt binding differs")
        if prior["status"] == "reclaimed":
            if upload.exists() or upload.is_symlink():
                raise ValueError("staging reappeared after reclamation")
            return prior
    # Validate the canonical replacement independently of the disposable copy.
    with zipfile.ZipFile(archive_path) as archive:
        names = archive.namelist()
        if len(names) != len(set(names)):
            raise ValueError("retained archive has duplicate entries")
        for name, entry in entries.items():
            info = archive.getinfo(name)
            if info.is_dir() or info.file_size != entry.size_bytes:
                raise ValueError("retained archive differs from upload manifest")
            with archive.open(info) as stream:
                _verify_stream(stream, entry)
    observed = {}
    directories = []
    expected_directories = {parent.as_posix() for name in entries
                            for parent in PurePosixPath(name).parents
                            if parent.as_posix() != "."}
    if upload.exists() or upload.is_symlink():
        _ordinary_path(upload)
        if not upload.is_dir():
            raise ValueError("upload staging is not a directory")
        pending = [upload]
        while pending:
            parent = pending.pop()
            for path in parent.iterdir():
                _ordinary_path(path)
                name = path.relative_to(upload).as_posix()
                if path.is_dir() and name in expected_directories:
                    directories.append(path)
                    pending.append(path)
                elif path.is_file() and name in entries:
                    with path.open("rb") as stream:
                        _verify_stream(stream, entries[name])
                    observed[name] = path
                else:
                    raise ValueError("unexpected entry in upload staging")
    if prior is None:
        if set(observed) != set(entries):
            raise ValueError("staging file set is incomplete")
        _write_receipt(receipt_path, {**binding, "status": "verified"})
    # The receipt is durable before unlinking. An interrupted closeout can
    # revalidate the archive and any remaining subset and finish safely.
    for path in observed.values():
        _ordinary_path(path)
        path.unlink()
    for path in sorted(directories, key=lambda value: len(value.parts), reverse=True):
        path.rmdir()
    if upload.exists():
        upload.rmdir()
    result = {**binding, "status": "reclaimed"}
    _write_receipt(receipt_path, result)
    return result
