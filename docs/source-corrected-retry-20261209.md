# Source-corrected retry candidate

Date: 2026-12-09. The final code commit is pushed on the reviewed
`codex/source-corrected-retry-20261209` branch. Partition R4 v3 adopted the
exact pin after installation, source binding and offline acceptance; provider
retry execution remains consumer-owned.

Final source candidate commit: `a13b4b190bd4a243cabeeb0ef1b5a604adfd7e3c`.
It extends `747ba07e77dd9ec5200a0b339547a34900c02052`, which independently
bounded pre-create and source-corrected retries. Consumer acceptance exposed a
second gap: rebuilding file hashes and sizes under the same approved transfer
envelope still failed the retry scope check. The new candidate verifies exact
paths, directions and byte ceilings while binding both manifest hashes. Its
wheel is 144,484 bytes, SHA-256
`e017970885e0afc710597a4d209f306abde1476771de6a3530bc8d07cbd9fb88`. A clean
Python 3.12 install from the exact VCS revision passed the 29 contract tests
and 65 execution-store tests. Its installed 42-module package tree is
`33cff92ee50f23ad650f73bcb3f1ba3fd57bb87bf68e5f0074891951d5e9cdac`. The
wheel contains no tests, consumer data or run artifacts. Validation used
synthetic local fixtures; no provider was accessed.

## Contract

`RetryPolicy.max_source_corrected_retries` defaults to zero and accepts only a
finite integer from zero through three. Its allowance is separate from the
existing `max_precreate_retries`; the durable attempt ordinal is still bounded
by the sum of those allowances and `max_attempts`. A source-corrected retry
requires a prior create-claimed attempt that is terminated, has a confirmed
Pod identity, and records the ordered successful upload, failed workload, and
successful cleanup stages. The consumer must present a different source digest
under the same project, job, approval, project policy, and retry policy. The
store records an evidence digest and verifies its own attempt lifecycle,
approval, source change, stage events, idempotency, and retry count before the
next reservation.

The evidence digest is an attestation from the consumer, not independently
verified scientific evidence. The store cannot decide that a result is
scientifically acceptable, prove what files were uploaded, authenticate the
provider, or guarantee final billing. A consumer must independently reconcile
the exact Pod and billing exposure, check its local evidence for a completed
result, and enforce the approved aggregate budget before it records the proof.
The default-zero setting leaves existing users on their prior behavior.

A source correction may change transfer hashes and file sizes only while the
exact member paths and upload/download directions remain the same and both
original finite byte caps remain unchanged. The typed proof records hashes of
both manifest payloads. This checks the transfer envelope, not file contents;
the consumer must still review every changed file against the approved data
boundary before upload.

## Offline validation

The final candidate was compiled and the contract suite passed 29 tests. The
full execution-store suite passed 65 tests, including a synthetic source correction
after a terminal workload failure, accepting changed file hashes within an
unchanged transfer envelope, rejecting an added manifest member, an unchanged
source, an ineligible attempt and a changed retry policy, acceptance of the
single additive legacy field, and preservation of the existing pre-create retry
proof path. It also rejects a second pre-create reservation when the separate
source-correction allowance remains available. These tests use local SQLite
and synthetic events; they make no provider calls and authorize no resource
use. The full library suite passed 269 tests with one Windows
directory-symlink capability skip.

## Consumer assessment

| Consumer | Current package pin | Applicability and disposition |
| --- | --- | --- |
| Partition | `a13b4b190bd4a243cabeeb0ef1b5a604adfd7e3c` | Adopted by R4 v3 after the exact VCS install and package-tree hash check. Consumer source `1143cd0` preserves the approved scope and binds the exact transfer envelope; the 11-test R4 suite and supporting offline checks pass. The allowance stays opt-in and bounded by that consumer's approval and controller. |
| Hybrid | `7b05d905d9526e3fc9c459c43b97b460409cc4c7` | No current source-corrected retry use case is recorded. The default remains zero; keep the pin and revisit only if a reviewed Hybrid run requires a corrected-source retry and its own exact guard and source binding pass. |
| MIAP | `45bd66259d9a3dad4603509fb0678a0c73ee14dc` | No current source-corrected retry use case is recorded. Existing batch recovery and retry policy remain unchanged; keep the pin and revisit only for a named MIAP correction workflow with offline acceptance and source binding. |

This candidate adds an internal optional contract field; it does not claim a
general schema migration, production qualification, or automatic adoption. The
focused consumer update belongs in each affected consumer repository. Private
run logs, data, and results do not belong in this shared repository.
