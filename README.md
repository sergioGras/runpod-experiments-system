# RunPod experiments system

Shared infrastructure for autonomous research experiments using RunPod. Current foundations include local budget accounting, provider access, guarded lifecycle components and incremental artifact collection. Live qualification and spending authorization belong to each consuming project.

The [cross-project unification roadmap](docs/unification-roadmap.md) proposes the common execution contracts and staged migration for the three consuming projects. It describes planned work, not currently supported capabilities.

Development status: M0 and M1 are complete. M2's read-only provider adapter now
includes synthetic-tested parsers for the documented REST v2 billing and
resource-quote shapes. M2 remains open pending account-level qualification of
billing behavior. The isolated design branch contains an internal SQLite
admission/accounting store, a store-backed cleanup supervisor, and a
store-backed one-shot create controller with offline test evidence. It binds a
fresh quote, selected region, registered SSH-key fingerprint, project inventory,
and independent supervisor state to a durable one-use create claim. The create
path is connected to the internal serial engine, with passing complete fake
CPU and GPU attempt scenarios. It has not been qualified against a RunPod account.
The internal M10 preview uses execution-store schema v6, adds a parent
admission scope, retains an explicit quiescent serial-store v4 migration, and
provides a bounded runner that executes separately approved
child jobs through independent serial-engine supervisors. Parent/child admission,
process-race, installed wheel/sdist and focused consumer adapter tests pass with
synthetic fixtures. Same-group concurrent create claims verify sibling
lifecycle projections and fail closed on a corrupt peer. The two-child
fake-provider path confirms independent watchdogs, exact cleanup and sibling
failure isolation. Partition also has an
opt-in adapter preview mapping its P020 parent/child limits and guarded API to
the shared store. The CPU/GPU rule is per child: a CPU-suitable child remains
CPU even when a sibling requires a GPU. P020's active coordinator and custom
worker lifecycle are not cut over. M3 through M6 qualification remains open;
no active consumer entrypoint or package pin adopts the preview. These changes
are not part of the pinned 0.1.0 package; existing consumers and their current
package pins remain unchanged.

The latest isolated candidate uses contract schema v4 and execution-store
schema v6 (the M10 parent/child extension is retained). Approval scopes can
bind an allowlist of secret environment-variable names; values are supplied at
runtime through a bounded direct-SSH stdin channel
and are excluded from command arguments and worker logs. This is synthetic-only
engineering evidence, not a released or consumer-adopted capability.

The source-corrected retry candidate adds an opt-in finite retry allowance for
a terminal workload failure after a consumer records a corrected source. The
store requires the same project/job/approval scope, a changed source digest,
successful upload, a failed workload stage, successful cleanup and a bounded
evidence digest. It does not decide whether a scientific result is acceptable;
the consumer must check that before recording the retry proof. The default is
zero, existing pre-create retry controls remain separate, and the feature is
not part of the released package. See the [candidate record](docs/source-corrected-retry-20261209.md).

Detailed design and development documents:

- [Consumer interface](docs/consumer-interface.md)
- [Architecture and principles](docs/architecture.md)
- [Implementation milestones and consumer migrations](docs/implementation-plan.md)
- [Current evidence audit and ordered remaining work](docs/status-and-remaining-plan-20261113.md)
- [Testing, acceptance and rollback](docs/testing-strategy.md)
- [Contribution and consumer maintenance rules](CONTRIBUTING.md)

These documents define the target design. Current package capabilities are described below.

## Principles

* The owner sets one aggregate USD maximum per experiment round. It is a ceiling, not a spending target. Estimated cost and runtime are planning inputs, not additional owner-set caps.
* Do not require or check account balance against the approved cap before attempting an approved experiment. The provider may reject provisioning for unavailable funds; record that operational outcome and keep enforcing the experiment's aggregate cap.
* Account for all attempts, setup and cleanup. Record actual provider charges when available; reconcile delayed billing. Local accounting is best effort and cannot guarantee a hard provider-side cap.
* Preserve attempt history and collect results incrementally so interruption does not erase completed work. Retry useful corrective work within the remaining envelope.
* Projects retain their own data boundaries, approvals, run identities and resource ownership. Shared credentials do not grant one project authority over another project's resources.
* The caller remains responsible for owner approval, provider reconciliation, cleanup and data disclosure. A library function or an allocated wallet balance does not by itself authorize a particular experiment.

## Current foundation

The store-backed serial GPU path supports opt-in first-use SSH host-key
pinning via `AttemptWorkload.gpu_host_key_tofu`. After the guarded create
binds the exact Pod, the separate supervisor verifies its static profile,
region, rate and direct SSH route. It scans the endpoint's Ed25519 host key
without sending credentials, binds the digest to the attempt, and runs its
fixed GPU query with strict host-key checking. The workload and transfer
gates still require verified GPU evidence. Existing callers can supply a
pre-pinned key in the default mode. First-use pinning depends on the
provider-reported endpoint and does not verify the first key out of band.
The supervisor keeps the last sanitized startup phase and diagnostic code in
its exact-attempt state through an overall attestation deadline and a same-boot
supervisor restart. This distinguishes provider endpoint discovery, first-use
host-key scanning, the strict SSH GPU probe, and GPU evidence validation. The
scanner's own timeout leaves one second for it to exit before the hard local
deadline when the remaining budget permits. It
never stores raw SSH output or key material as diagnostic text.
The internal serial workload can bind an explicit absolute scanner executable
to the detached supervisor and request OpenSSH quiet mode when a reviewed
client emits banner comments. Quiet mode is opt-in. Cleanup restarts preserve the
attempt's TOFU, scanner and cleanup-window options. The default PATH lookup and
behavior are unchanged. Consumers must bind the selected executable's identity
in their source/config plan; client selection does not authenticate the first
observed host key.

If the exact bound Pod is observed missing or terminated before GPU
attestation, and no local stop request or prior attestation event exists, the
supervisor records `gpu_pod_ended_before_attestation` as a transient read
failure before confirming absence. The serial engine preserves that typed
failure if the supervisor exits in the same interval. This makes provider-side
early termination distinguishable from an unresolved create or a policy
rejection; retry still requires the caller's exact cleanup, budget and retry
checks.

Callers can also set `AttemptWorkload.reserve_cleanup_window` to have the
supervisor start cleanup when the recorded attempt runtime expires, even if a
transfer or worker is still running. The cleanup path and full exposure
reservation remain active. These are additive options. Partition is the
first intended adopter; Hybrid and MIAP keep their existing settings and pins.

`runpod_experiments.budget.BudgetLedger` persists a cap, idempotent charges and estimated attempt exposures in SQLite using integer microdollars. The create path reserves exposure before provisioning and retains it after an ambiguous response until charges are reconciled. Delayed or unknown costs beyond that estimate must also be accounted for. This is accounting, not a provider billing limit.

`runpod_experiments.runpod.RunPodClient` reads paginated Pod inventory, exact Pod details, CPU/GPU catalog records and exact-Pod billing via REST v2. `pod_billing` sends the Pod ID and a bounded billing interval; `ProviderAdapter.observe_pod_billing` validates the response query metadata and explicit record period, then maps `totalAmount`, `podId`, `startTime` and `endTime` into immutable `BillingObservation` records. It rounds amounts upward to microdollars and hashes the complete response without retaining raw rows. Missing or changing billing rows do not prove zero final cost and must not release a local exposure reservation. Billing and quote shapes have synthetic tests only; account-specific behavior has not been qualified. Normalized CPU/GPU quotes include conservative host-RAM or VRAM-per-card evidence, and GPU catalog lookup can request a CUDA floor; regional availability remains an explicit quote field. `ownership.delete_attempt` requests deletion only after the stored project, exact Pod ID and live Pod name match. Credentials and raw inventory must remain private.

`attempts.AttemptLedger` persists unique attempts and a one-time create claim. `registry.ProjectRegistry` validates cooperating project prefixes. `controller.create_attempt` checks a live supervisor heartbeat, project namespace, remaining estimated budget and instance inventory before one create request; a unique name and durable claim allow the supervisor to reconcile an ambiguous response. CPU and GPU planning helpers bind the exact request to the current Secure catalog rate and capacity, and the supervisor compares nested provider shape fields while allowing extra reported metadata. GPU regional availability still needs a separate current check and the supervisor verifies the actual scheduled data center. `supervision.CleanupMonitor` monitors the pinned resource shape and hourly ceiling, guards deletion, and requires three consecutive reconciled absence observations before recording termination. `run_supervisor` adds heartbeat and stop latching; `supervisor_process.launch` starts it in a separate process. A hashed policy file binds the supervisor to the shape and hourly ceiling checked at create. `planning.runtime_from_remaining` derives a time envelope from the remaining aggregate cap and a current price estimate. These are locally tested components and accident-prevention guards, not provider IAM or an integrated paid controller. They require all cooperating local controllers to share the same ledger and namespace registry; they do not coordinate other hosts or uncooperative account users.

The design branch also adds `StoreCleanupMonitor` and
`supervisor_process.launch_execution_store` for an existing M3 attempt. This
path reconstructs the selected CPU/GPU profile from hash-verified plan documents,
checks live identity, region, CPU shape, image digest, disk, mount state and
hourly rate, and only deletes through the store-backed ownership guard. It checks
GPU identity/count, vCPU and host system RAM minima, and the CUDA floor. Per-card
VRAM requires supervisor-bound SSH runtime evidence before GPU workload access.
Callers can opt into `stop_on_controller_exit=True` when launching a store
supervisor. It uses a private pipe whose writer is held by the controller.
When the writer closes, the supervisor latches `controller_exited` on its next
poll and follows the existing guarded cleanup path. Keep the returned process
handle and its stdin open for the duration of the attempt. Existing callers
retain deadline/stop-file behavior unless they opt in. Consumers can adopt the
option without a store migration.

On Windows, detaching from the console does not necessarily detach from a
Windows Job. Start long-lived controllers through an operator-managed launch
context that survives tool shutdown. Qualify it with a synthetic controller
exit and the actual installed package. The pipe cannot help if the operating
system kills both processes or the host goes offline.

The detached supervisor persists its original monotonic deadline and boot
identity, holds a per-attempt OS lock, and latches cleanup after a detected reboot
or backward wall-clock movement. Boot identity currently supports Linux and
Windows; the Windows token is an estimate, and unqualified platforms fail closed.
The store-backed monitor is connected to the internal serial engine, with no
consumer adoption. Provider-detail
shape checks have synthetic evidence only;
account-level and live-host qualification remain open. Never run both supervisor
paths against one attempt.

`runpod_experiments.store_create.StoreCreateController` adds the matching
store-backed, one-shot create boundary. Before claiming, it verifies a ready
separate supervisor process and fresh heartbeat, checks account inventory for
name/project conflicts, confirms the selected public-key fingerprint is
registered, refreshes the CPU/GPU quote and selected-region availability, and
persists hash-bound preflight evidence. It then consumes one durable create
claim, rechecks the supervisor, and sends at most one create request. An
ambiguous response retains the exposure and requires reconciliation; this
controller never retries create or deletes an unknown resource. Fake-provider
tests cover the CPU/GPU request paths, stale/mismatched preflight, inventory and
SSH-key guards, supervisor changes, malformed responses, and ambiguous timeout.
This component is used by the internal serial engine; live qualification
and consumer integration remain open. The quote/catalog and SSH-key API paths still need
account-level compatibility checks before use with a real account.

`ProjectPolicy.provider_factory` binds a consumer-owned provider client factory
into the immutable project-policy, approval, and plan hashes. The serial engine
can resolve it for an exact attempt, and the detached supervisor and collector
reload it from the same stored policy. `GuardedProjectApiClient` routes reads and
mutations through the consumer's existing guarded API; `StoreProjectRunGuard`
requires the shared attempt's exact create claim or stopping identity at that
boundary. Consumer factories must be importable on the controlling host and
return the shared client protocol. Consumer plans must explicitly bind their
guarded factory; the default direct RunPod client is for internal development,
synthetic tests, and resuming older v3 records that predate this field. Those
older policy hashes are verified against their original stored representation.
Absolute consumer module roots are also included in the policy hash and passed
to detached supervisor/collector bootstraps, so child interpreters can load an
adapter that is not installed as a separate Python distribution.
The extension remains an internal preview, not a qualified consumer integration.

`runpod_experiments.ssh.SSHFetcher` downloads bounded named files over direct SSH using an existing key and a pinned known-hosts file. Store-backed upload and collection can explicitly select the provider's proxy route; `SSHProxySession` runs one finite command through its interactive PTY. Bounded large-file uploads and reads use digest-checked chunks, and uploads publish by atomic rename. `read_optional_file` distinguishes a missing progress file from an empty one while rejecting symlink/non-regular targets and bounding the returned snapshot. Direct remains the default. Proxy transport does not support raw binary streams, long-lived interactive protocols or resuming an interrupted file transfer. `collection_process` can run independently of the foreground controller and records the selected route; it rechecks the recorded provider ID/name and live endpoint on every poll, preserves changed snapshots, and retries failed files. `ArtifactStore` saves content-addressed local copies and a manifest. `upload.upload_bundle` checks an entire reviewed hash-pinned manifest before sending any file to the exact recorded Pod. Use a private local store and reviewed allowlists; callers must still approve disclosure and review the SSH host-key trust. Producers should publish complete files by atomic rename when coherent snapshots are required.

Caller-selected bundle uploads have a finite 7,200-second maximum. Collection timeouts remain capped at 3,600 seconds per file retrieval; the attempt deadline and supervisor checks still bound the complete lifecycle.

Upload, bounded remote launch, and result collection now also accept an `ExecutionStore` attempt. Those call paths verify the event chain, exact project/Pod identity, selected CPU/GPU shape and selected endpoint before opening SSH; direct remains the default, while upload and collection can select the proxy PTY route. A detached store-backed collector reopens only the configured project store and its bound attempt, including the explicit route and the plan's per-file and aggregate result limits.

Store-backed upload waits for the selected SSH endpoint of the same owned
Pod within the upload timeout. It checks attempt health between polls and
fails on a stopped Pod, a malformed endpoint, or an ownership mismatch.
SSH still authenticates with the caller's pinned host key. Interactive
binary processes expose `poll()` so the serial engine can observe exits
through the same process interface it uses for other workloads. Observing
an exit releases the private stderr log while leaving buffered stdout readable.

`serial_engine.SerialExecutionEngine` is an internal preview coordinator. `run_attempt` accepts one new, already reserved immutable attempt, starts the independent supervisor, uses the guarded one-shot create, performs hash-checked upload, collects allowlisted results, runs either a bounded direct workload process or a consumer-supplied `InteractiveDriver` over a direct binary SSH session, and requests cleanup. Interactive drivers declare message-size and per-I/O time limits; the engine checks supervisor and collector health around each stream operation. Consumer protocol logic and its local computation remain caller-owned and must be finite. Proxy workloads still require a workload-specific process launcher. `run_job` applies only the plan's finite retry policy and calls a consumer-supplied reservation callback for each fresh quote and immutable attempt; it retries only an allowed typed failure after the previous attempt is terminal and cleanup is confirmed. `recover_attempt` closes interrupted stage records without replaying workload code and asks the surviving collector and supervisor to finish cleanup. If the supervisor is stale or cleanup cannot be confirmed, the result remains in reconciliation. The attempt outcome deliberately leaves the scientific verdict `NOT_EVALUATED`. This is not yet a stable consumer API or production engine: scientific output verification and consumer approval adapters are open. GPU access requires the detached supervisor's attempt-bound runtime evidence before upload or SSH and remains unqualified against a live provider.

`parallel_engine.ParallelExecutionEngine` is an internal M10 preview. Its
`run_group` accepts a bounded wave of already-reserved child jobs, verifies each
child's immutable parent binding, and runs them concurrently through the serial
engine. A child exception is returned as a sanitized per-child outcome and does
not cancel its sibling. Parent total commitment, active hourly rate, slots and
deadline are enforced transactionally by `ExecutionStore.reserve_attempt` when
each child attempt is reserved; a child retry callback must reserve under that
same parent scope. The engine does not claim that one Pod provides isolation
between logical worker roles, and this API is not yet stable or deployed by
Partition.

`RetryPolicy.max_attempts` remains the limit on provider create claims. A plan may
also declare a small, finite `max_precreate_retries` allowance and exact sanitized
error codes. The store admits an extra reservation ordinal only when the previous
attempt is durably cancelled with no create claim, no Pod and no remaining cost
hold, and its hash-chained `resource_mismatch` failure record matches the same
approval and retry policy. Ambiguous creates and other failures do not qualify.
Existing plans keep the default of zero extra reservations.

Each `ExecutionPlan` contains only CPU profiles or only GPU profiles. Use a
CPU-only plan when CPU satisfies the workload; use GPU profiles only for an
approved workload that requires an accelerator. Retries can choose another
eligible profile of the same kind but cannot silently escalate from CPU to GPU.
The shared contract checks this consistency; the project's approval adapter
must validate and bind why GPU is needed.

`gpu_runtime` defines the typed contract for bounded per-card `nvidia-smi` evidence; `gpu_probe` selects the version-banner line from the default timestamped output and runs the fixed direct-SSH query only from the detached supervisor. Synthetic tests cover the bordered banner format. The monitor persists the proof deadline and a sidecar digest in the store event chain. Every store-backed GPU SSH entry point reloads the evidence against the exact plan, attempt, Pod, profile and current known-hosts bytes. Missing or invalid proof causes cleanup, while provider shape checks remain in force. This is an internal synthetic-test implementation, not provider-signed hardware attestation or live account qualification.

`runpod_experiments.interactive_ssh.SSHInteractiveProcess` starts a long-lived direct SSH command only after rechecking exact attempt/Pod identity and RUNNING state. With an `ExecutionStore`, it verifies the stored lifecycle chain, project namespace, selected region and live CPU/GPU shape before reading the direct endpoint; a GPU session also requires the supervisor's current attempt-bound runtime evidence and matching known-hosts policy. It requires the previously pinned host key, separates binary stdin/stdout from a private stderr log, bounds each message/read and applies backpressure with a bounded queue. It supports interactive request/response protocols where the trusted client performs a nonlinear operation between encrypted server calls. The caller must still keep the independent supervisor active, use a finite remote timeout, implement protocol framing/size limits, and terminate the process on failure; this transport is not a provider lifecycle or budget controller.

The shared supervisor freshness limit is 60 seconds. A CPU cleanup poll can make two sequential bounded RunPod requests—account inventory and exact-Pod detail—at 20 seconds each by default, so the 60-second limit allows their combined request budget plus margin while remaining finite. The serial engine reports distinct supervisor guard failures for readiness, identity, stopping, termination, clock, invalid/future/stale heartbeat and deadline. A stale or stopping supervisor still fails closed and triggers cleanup.

Heartbeat publication retries only recognized Windows sharing or access errors during atomic replacement, with up to 3.175 seconds of total backoff. An exhausted replacement or another write error still latches cleanup and records `supervisor_state_write_failed`; the next successful state publication includes bounded `state_write_failure` evidence (stage, exception type, OS error numbers and replacement-attempt count) without raw exception text. Required heartbeat identity and freshness checks are unchanged. Consumers pinned to older Git revisions can adopt this behavior by upgrading their pin and validating the installed artifact.

Install the package into an isolated Python 3.11+ environment with `python -m pip install .`, pinned to a reviewed source revision by the consuming project. Run `python -m unittest discover -s tests` for local tests. No credentials, private results, weights, or run databases belong in Git.

`examples/remote_hello.py` is a deterministic synthetic workload that atomically checkpoints and verifies each completed step. `examples/remote_hello_runner.py` composes a candidate CPU request, supervisor, upload, execution, collection and cleanup. A fake-provider driver test passes; the runner has not been uploaded or run on RunPod. An approval reference is a record, not proof of owner approval. The SSH bootstrap uses trust on first use: it pins the first observed key without independently authenticating it. The project must explicitly review that boundary before disclosure.

Before paid execution the system still needs account-wide coordination, qualification of the independent supervisor and collector, independent review of the runner and its trust boundary, and integration with each project's own approval policy. The CPU path rechecks a current catalog quote but storage and other cost estimates can differ from billing. The legacy M2 controller supports one active instance; the internal v5 store can admit at most two cooperating resources on its configured host, but does not coordinate another host or uncooperative account users. The package suite uses local subprocesses and provider test doubles; consuming projects maintain their own live qualification evidence. The Windows supervisor requests prevention of automatic idle sleep; explicit sleep, power loss or process failure can still interrupt it.

## Supervisor error evidence

The supervisor preserves the most recent sanitized ExecutionError code as
last_error_code alongside last_error_type. It never persists exception text.
This adds diagnostic detail without changing heartbeat decisions or the
execution-store schema.

## Finite interactive I/O and stage evidence

`binary_process.BinaryProcess` provides finite-lifetime local binary subprocess pipes with bounded output queues and timed sends/receives. A stalled send terminates its process instead of waiting indefinitely for stdin to drain. Shutdown cancels queue backpressure so an unread full output queue cannot strand the reader thread. The lifetime timer kills the child even while native work blocks; this bounds that child process only, not arbitrary descendants or provider billing.

`SSHInteractiveProcess` reuses those pipes, adds finite connection/keepalive settings, and launches the remote command with GNU timeout plus a five-second kill grace. The local SSH lifetime also remains bounded. These controls terminate a transport/workload process; callers must still reconcile the provider Pod through the independent lifecycle supervisor. Preparing client keys before opening SSH remains appropriate; keepalives do not prove or repair every remote idle policy.

`telemetry.StageJournal` flushes/fsyncs stage starts, ends and exceptions with process peak RSS observations. A killed native call leaves its started stage available for collection. Windows uses PeakWorkingSetSize; Linux uses ru_maxrss converted to bytes. These are process peaks, not per-stage allocation deltas or whole-machine usage. Callers choose export-safe fields and private journal paths.

Validation: 47 local tests passed, including real child-process stalled-input, full-output-queue shutdown, lifetime termination and retained partial-stage tests. No provider resource or credential is used by these new tests.

`create_attempt(..., cleanup_reserve_seconds=120)` now accepts the caller's declared positive cleanup margin. Both the remaining-budget runtime check and pre-create exposure reservation use that value, so a 180-second cleanup plan reserves its full cost instead of silently assuming 120 seconds. The existing default is retained for callers that already use 120 seconds; tests cover a larger reservation and invalid boolean input.
