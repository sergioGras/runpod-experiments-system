# Supervisor state read race correction

Date: 2026-12-16. Initial correction: `9d7e74bf672f2a5340dceaa63a63ad4127c50b3c`. Retry-evidence correction: `a683216d696ccb0c1f63848846be8a13c4ea7bf8`.

## Finding

Partition R6 attempt A1 completed provider creation, strict SSH host-key
pinning, GPU attestation, upload, collector setup and the generated CUDA gate.
The worker started, then the workload stage failed with the sanitized code
`supervisor_state_unavailable`. Cleanup and exact Pod absence were confirmed;
the final supervisor state file was valid. The engine did not retain the
underlying OS exception, so a transient Windows file-access race during the
supervisor's atomic `os.replace` remains the leading explanation, not a proven
root cause. R5 completed with the same prior package pin, which is consistent
with an intermittent race.

## Correction and evidence

`SerialExecutionEngine._read_state` now retries OS-level `lstat` or read errors
up to three times, with 10 ms between attempts. It still requires a regular
file no larger than 65,536 bytes, checks the bytes read against that limit, and
fails closed after persistent errors. Unsafe and malformed content is not
retried. Synthetic tests reproduce a one-read `FileNotFoundError`, persistent
absence, and malformed JSON through the real static entry point.

The first exact VCS install resolved to commit
`9d7e74bf672f2a5340dceaa63a63ad4127c50b3c`, installed tree SHA-256
`3becd5e4edc30f963d8f745609fc5eb976b3e9b9706295bec099534ebbf7778b`, and
wheel SHA-256
`c255b1421a62afc5f0070d1e2d3c4fd7ec7ca4e3e534eec7b7e6154329774a21`.
The focused GPU supervision suite passed 22 tests both from the source checkout
and against the installed package. The full library suite passed 272 tests
with one platform capability skip. Tests used local synthetic state and fake
providers; no provider was accessed.

### Retry-evidence correction

After the first correction, Partition R6 A1's cleaned operational failure was
eligible in the consumer wrapper for one source-corrected retry, but the shared
`ExecutionStore` accepted only `workload_exit_nonzero` / `WORKLOAD_FAILURE`.
The exact `RECONCILIATION_REQUIRED` plus `supervisor_state_unavailable` pair
was therefore rejected before a durable reservation. The consumer supplied
evidence that upload had completed and cleanup had succeeded. The failure
remained pre-create: no second reservation, provider upload, Pod or charge.

Commit `a683216d696ccb0c1f63848846be8a13c4ea7bf8` permits that exact additional
pair while retaining the complete-upload, successful-cleanup, sequence and
other source-correction checks. Malformed supervisor state is not eligible.
The focused `tests.test_execution_store` suite passed 67 tests from the source
checkout and against the exact installed VCS package. The 274-test full suite
had one timing-sensitive setup-timeout assertion fail (`stopping` was observed
instead of `terminated`); that test passed alone in 3.105 seconds. No provider
was accessed.

## Consumer disposition

The state-read retry is applicable wherever `SerialExecutionEngine` reads
supervisor state. The source-corrected retry pair is applicable only where a
consumer deliberately supports a cleaned, fully uploaded operational failure
as retry evidence.

| Consumer | Current disposition |
|---|---|
| Partition | R6 candidate controller now names exact pin `a683216` and its local-VCS tree; its 17 focused offline tests pass. Source `08a43cb` is pushed. The active approved packet remains historical v3 at pin `9d7e74b`: rebind refused because its receipt had less than the controller's full 6h30m attempt window. No R6 adoption or retry create has occurred. R4/R5 and R6 A1 historical pins remain unchanged. |
| Hybrid | Preview remains at pin `9d7e74b`; the retry-pair correction is inapplicable to its current workflow because it does not use this source-corrected retry path. Its local integration branch is nine commits ahead of its authorized remote, including earlier unreviewed work, so no pin update or push is recorded. Revisit after branch review and exact offline acceptance/source binding. |
| MIAP | Pin `45bd66259d9a3dad4603509fb0678a0c73ee14dc` remains. The common state-read correction is relevant only to its opt-in qualification-engine path; adoption is deferred until that path is in scope, offline acceptance/source binding pass, and historical MIAP billing is reconciled. No approval or budget transfers from Partition. |

Pushing the shared revision publishes it but does not change consumer pins.
