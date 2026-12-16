# Supervisor state read race correction

Date: 2026-12-16. Candidate source commit: `9d7e74bf672f2a5340dceaa63a63ad4127c50b3c`.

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

The exact VCS install resolved to commit
`9d7e74bf672f2a5340dceaa63a63ad4127c50b3c`, installed tree SHA-256
`3becd5e4edc30f963d8f745609fc5eb976b3e9b9706295bec099534ebbf7778b`, and
wheel SHA-256
`c255b1421a62afc5f0070d1e2d3c4fd7ec7ca4e3e534eec7b7e6154329774a21`.
The focused GPU supervision suite passed 22 tests both from the source checkout
and against the installed package. The full library suite passed 272 tests
with one platform capability skip. Tests used local synthetic state and fake
providers; no provider was accessed.

## Consumer disposition

The change is in the common serial supervisor path and is applicable to
consumers that use `SerialExecutionEngine`. Partition R6 is preparing a
source-bound adoption; its R4/R5 and R6 A1 package records remain historical.
Hybrid and MIAP have their own integration repositories and must complete
their existing offline acceptance and source-binding checks before adopting
this exact pin. No consumer pin changes merely because this shared revision
was pushed.
