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

## Supervision and cleanup

The monitor polls the exact owned Pod after its ID is bound. A healthy poll
uses the exact detail endpoint; broad inventory is reserved for an unbound
create or for absence and termination reconciliation. A heartbeat timeout
means timely supervision was lost; classify it with stage events and exact
cleanup state.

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

## Upgrade

The sanitized diagnostic field is additive and does not change approval,
execution-store schema, heartbeat policy or scientific verdicts. The optional
controller-exit setting requests cleanup when the controller exits. Update the
immutable package pin, verify the installed revision and run consumer
conformance checks before launching new work. Existing attempts keep their
original runtime and plan. Each consumer owns its approval, disclosure boundary,
scientific checks and billing reconciliation.
