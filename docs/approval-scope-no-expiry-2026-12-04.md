# Non-expiring owner approval scopes

## Finding

Hybrid's approved operating rule keeps an experiment approval active until the
experiment closes, its attempts or aggregate cap are exhausted, the owner
revokes it, or its scientific or disclosure scope materially changes. The
shared `ApprovalScope` previously required `expires_epoch`, so a consumer had
to invent a scheduled owner deadline even when none was approved.

## Change

`ApprovalScope.expires_epoch` now accepts `None`. When set, the existing owner
deadline is enforced unchanged. When absent, immutable approval documents store
JSON `null`; the legacy non-null SQLite projection stores the year-9999 epoch
sentinel. Attempt admission, execution, watchdog and cleanup remain bounded by
each `AttemptPlan`'s finite deadline, its runtime and cleanup limits, and the
approval's finite attempt, hourly and aggregate spending caps. Admission-group
expiry remains finite because it is an operational parent deadline.

The focused regressions validate both contract behavior and a second bounded
attempt using the same scope ten years after its first attempt. Existing finite
approval documents and store rows retain their current representation.

## Consumer impact

This changes the shared package API without requiring a store schema migration.
Consumers that use no-expiry owner approvals should pass `expires_epoch=None`
and pin the exact shared commit. Consumers with owner-imposed deadlines keep
passing their existing integer value. Hybrid is the first planned adopter in
`HYB-005H`; its package pin and local consumer checks must be updated before any
RunPod launch. No other consumer package pin or state is changed by this patch.

## Validation

- `python -m unittest discover -s tests -p test_contracts.py`: 30 passed.
- `python -m unittest discover -s tests -p test_execution_store.py`: 61 passed.
- `python -m unittest discover -s tests`: 262 passed, one platform capability
  skip.
- `git diff --check`: passed.

No credentials, provider requests, consumer source, or consumer state were
accessed for this change.
