# RunPod library consumer interface

These are the entry points for the store backed serial runtime. Consumers pin
the full Git commit of a reviewed build and use the same installed package in
the controller and its detached processes.

| Interface | Consumer responsibility |
| --- | --- |
| `contracts.ProjectPolicy`, `ApprovalScope`, `ExecutionPlan`, `TransferManifest` | Bind the project, owner approval, resource limits, source and permitted files. Supply the project's guarded provider factory when required by its integration. |
| `StateStoreConfig.open_execution_store(project_id)` and `ExecutionStore.reserve_attempt(plan, attempt, pod_name)` | Use the project’s private state on its controlling host. Reserve the exact approved attempt before launch. |
| `SerialExecutionEngine.run_attempt(plan, attempt_id, workload, ...)` | Supply an `AttemptWorkload`, the local public key path and an optional `InteractiveDriver`. The engine handles the guarded lifecycle for one new reservation. |
| `SerialExecutionEngine.recover_attempt(plan, attempt_id, ...)` | Use the original plan and attempt ID to resume collection and cleanup after interruption. Recovery does not replay the workload or create another Pod. |
| `SerialAttemptResult.outcome` and `.stage_events` | Check operational status, cleanup, billing and stage error codes separately. The consumer verifies scientific results and decides whether a new attempt is authorized. |

## Supervision and cleanup

The store backed monitor polls the exact owned Pod once its ID is bound. It
checks live identity and resource policy through that detail response. Inventory
is still used to reconcile an unbound create and to confirm absence when the
exact Pod is missing or terminated. A heartbeat timeout means the controller
lost timely supervision. Use the stage events and exact cleanup state to
classify the interruption.

Set `stop_supervisor_on_controller_exit=True` on the serial engine to request
guarded cleanup if its controller exits. Direct callers of
`supervisor_process.launch_execution_store` use `stop_on_controller_exit=True`
and keep the returned process handle and stdin open for the attempt. Qualify
the launch context and installed package on the actual controlling host.

## Upgrade

The exact Pod polling change keeps the API and persisted schemas compatible.
Adapters still need exact Pod lookup and inventory methods. Pick up the fix by
updating the immutable pin, verifying the installed revision and running the
consumer's synthetic conformance checks before launching new work. Keep
existing attempts with their original runtime and plan. The consumer owns its
approval, disclosure boundary, scientific checks and billing reconciliation.

An approved aggregate cap is not a wallet-balance prerequisite: consumers do
not need to query or require account funds equal to the cap before launch. A
provider funding rejection is an operational outcome. The consumer must still
enforce its own approved aggregate cap and bounded cleanup policy.
