# Source-corrected retry candidate

Date: 2026-12-09. Status: implemented and locally verified in the isolated
`codex/source-corrected-retry-20261209` worktree; not released and not yet
consumer-adopted at this record's creation.

Candidate source commit: `e765cd52cd1f57ab7dbce71adb796873061e9125`. Its full
source suite passed 268 tests with one Windows directory-symlink capability
skip. The wheel built from that commit is 143,511 bytes, SHA-256
`0def90d77799b7e76c7fe892d3b2f67660ad069ad8dd9f3de77e20691f446c1e`. A clean
Python 3.12 install from that wheel passed 29 contract tests and 64
execution-store tests. The installed 42-module package tree is
`3556ab6b81071adcd63bb25803bc63e118f9d1e232f53656709ab3a3bb4cd9da`; the
47-member wheel contains no tests, consumer data, or run artifacts. This is
local synthetic validation; no provider was accessed.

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

## Offline validation

The candidate was compiled and the contract suite passed 29 tests. The full
execution-store suite passed 64 tests, including a synthetic source correction
after a terminal workload failure, rejection of an unchanged source, rejection
of an ineligible attempt, a changed retry-policy rejection, acceptance of the
single additive legacy field, and preservation of the existing pre-create retry
proof path. These tests use local SQLite and synthetic events; they make no
provider calls and authorize no resource use. The full library suite also
passed 268 tests with one Windows directory-symlink capability skip.

## Consumer assessment

| Consumer | Current package pin | Applicability and disposition |
| --- | --- | --- |
| Partition | `979304c7fb619031ee1f7dd7cd8eca5cf8eb2539` | Applicable to the approved R4 recovery after its recorded pre-worker runtime failure. Adopt only after the installed candidate, source binding, controller guards and offline R4 acceptance pass. Preserve the active attempt and approval history. |
| Hybrid | `7b05d905d9526e3fc9c459c43b97b460409cc4c7` | No current source-corrected retry use case is recorded. The default remains zero; keep the pin and revisit only if a reviewed Hybrid run requires a corrected-source retry and its own exact guard and source binding pass. |
| MIAP | `45bd66259d9a3dad4603509fb0678a0c73ee14dc` | No current source-corrected retry use case is recorded. Existing batch recovery and retry policy remain unchanged; keep the pin and revisit only for a named MIAP correction workflow with offline acceptance and source binding. |

This candidate adds an internal optional contract field; it does not claim a
general schema migration, production qualification, or automatic adoption. The
focused consumer update belongs in each affected consumer repository. Private
run logs, data, and results do not belong in this shared repository.
