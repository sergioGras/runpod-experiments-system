# RunPod library consumer interface

Consumers pin the full Git commit of a reviewed build and load the same
installed package in the controller and detached processes.

| Interface | Consumer responsibility |
| --- | --- |
| `contracts.ProjectPolicy`, `ApprovalScope`, `ExecutionPlan`, `TransferManifest` | Bind the project, owner approval, resource limits, source and permitted files. Supply the project's guarded provider factory when required by its integration. |
| `StateStoreConfig.open_execution_store(project_id)` and `ExecutionStore.reserve_attempt(plan, attempt, pod_name)` | Use private state on the controlling host. Reserve the exact approved attempt before launch. |
| `SerialExecutionEngine.run_attempt(plan, attempt_id, workload, ...)` | Supply an `AttemptWorkload`, public key path and optional `InteractiveDriver`. The engine handles the guarded lifecycle for one new reservation. |
| `SerialExecutionEngine.recover_attempt(plan, attempt_id, ...)` | Resume collection and cleanup using the original plan and attempt ID. Recovery does not replay the workload or create another Pod. |
| `SerialAttemptResult.outcome` and `.stage_events` | Review operational status, cleanup, billing and stage error codes separately. The consumer verifies scientific results and authorizes any new attempt. |
| `BinaryProcess.close()` | Direct users release the local pipe handles after the child exits. `SerialExecutionEngine` does this during workload cleanup for interactive processes. |
| `staging.reclaim_upload_staging(store, attempt_id, attempts_root=..., retained_archive=...)` | After saving the attempt evidence, hold the consumer controller lock and pass the private attempts directory and retained canonical ZIP. Reclaims only the exact attempt's disposable `upload` directory. |

## Supervision and cleanup

The monitor polls the exact owned Pod after its ID is bound. A healthy poll
uses the exact detail endpoint; broad inventory is reserved for an unbound
create or for absence and termination reconciliation. A heartbeat timeout
means timely supervision was lost; classify it with stage events and exact
cleanup state.

On Windows, atomic heartbeat publication retries recognized sharing or access
errors for up to 9.175 seconds of backoff. Persistent failures still request
cleanup, and unrelated I/O errors fail closed immediately. No API or schema
change is required. Consumers adopt the new exact package revision after
offline qualification and preserve historical attempt pins.

The supervisor state may include `last_error_type` and a sanitized
`last_error_code` for the latest monitor exception. Codes contain only a
bounded lowercase identifier; raw exception messages are not persisted. This
field is diagnostic evidence. The durable stage event and cleanup record remain
authoritative for attempt status.

`stop_reason` keeps the first latched cause through later termination polls.
Read it together with `last_error_code`, stage events and the cleanup record;
cleanup polling does not replace the original stop cause.

Set `stop_supervisor_on_controller_exit=True` on the serial engine to request
guarded cleanup if its controller exits. Direct callers of
`supervisor_process.launch_execution_store` use `stop_on_controller_exit=True`
and keep the returned process handle and stdin open for the attempt. Qualify
the launch context and installed package on the controlling host.

## Local upload retention

Call `reclaim_upload_staging` after each terminal attempt, including unsuccessful
workloads, once the consumer has preserved the result and diagnostics it needs.
The helper verifies the execution-store lifecycle and immutable transfer
manifest, checks the retained ZIP and staged files against the declared sizes
and hashes, and refuses unexpected files or linked paths. It writes a durable
`staged-upload-reclaim.json` receipt before removing the verified staging copy.
The receipt records the attempt, plan and manifest digests, retained archive,
file count and bytes. Repeating the operation resumes an interrupted closeout
or returns the completed receipt. Callers must retain the canonical ZIP and
keep the attempt directory and evidence; the helper does not clean other files
or change provider, accounting or scientific state. A refusal should be recorded
as a local maintenance outcome and does not change the workload verdict.

This is an opt-in consumer operation. Existing callers whose sole input is the
upload directory must retain it until they have established an independently
verified canonical replacement. No execution-store schema migration is required.

## Upgrade

The sanitized diagnostic field is additive and does not change approval,
execution-store schema, heartbeat policy or scientific verdicts. The optional
controller-exit setting requests cleanup when the controller exits. Update the
immutable package pin, verify the installed revision and run consumer
conformance checks before launching new work. Existing attempts keep their
original runtime and plan. Each consumer owns its approval, disclosure boundary,
scientific checks and billing reconciliation.

An opt-in source-corrected retry can follow `supervisor_stopping` during the
workload stage once the exact attempt has confirmed termination and successful
cleanup. The consumer must verify the intentional stop, reject retries with an
accepted result, and bind its evidence to a corrected source. The store still
checks the complete upload/workload/cleanup sequence, approval and retry limits.
No execution-store schema migration is required.

An approved aggregate cap does not require the account balance to equal it. A
provider funding rejection is an operational outcome. Each consumer still
enforces its approved aggregate cap and bounded cleanup policy.

## Persistent direct upload

Set AttemptWorkload.upload_progress_path to a fresh local JSONL path in the attempt directory to opt into persistent direct SSH. The receiver needs python3, sh and the same Unix utilities as direct upload. The command deadline is at most 90 seconds. Disconnects during append or publication use the existing bounded hash and offset reconciliation. Proxy and injected runners are excluded. The optional mode accepts 1 through 10800 seconds inside the existing attempt deadline. Existing callers retain the 7200-second maximum.

The log records published bytes, acknowledged partial bytes, retries and rates at transfer checks approximately once a minute. After ten minutes two consecutive five-minute checks with both cumulative and recent throughput below the required rate raise TimeoutError. Check progress independently of lifecycle cleanup. Upgrade the installed pin before setting the new option.

Proxy SSH usernames may begin with a digit because RunPod uses Pod identifiers in proxy login names. Direct SSH usernames retain the stricter Unix-style validation. Neither route permits leading hyphens, whitespace or shell metacharacters.

`SSHProxySession.read_optional_file` returns `None` when the file or its parent is missing. Its bounded snapshot is created exclusively with mode 0600 under `/tmp` and removed after the request. Existing non-regular and symlink targets remain invalid.
