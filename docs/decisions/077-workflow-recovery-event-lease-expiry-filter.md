# ADR 077: Filter workflow recovery events by lease expiry

## Context

Recovery event creation time records when a healthy worker processed an expired run. It can be
later than the actual lease deadline because workers recover leases while polling bounded batches.
Workflow-level history therefore cannot reliably select leases that expired during an incident by
filtering on recovery creation time.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. A lease
deadline filter closes a concrete operational query gap without inventing those contracts.

## Decision

Add optional `lease_expired_from` and `lease_expired_before` parameters to
`GET /v1/workflows/{workflow_id}/recovery-events`. Define a timezone-aware half-open interval with
an inclusive lower bound and exclusive upper bound. Normalize offsets to UTC, reject naive
timestamps and reversed ranges with the stable
`422 invalid_workflow_recovery_event_lease_expiry_range` response, and apply the predicates before
cursor traversal.

Lease-expiry bounds compose with outcome, expired-owner, recovery-time, and pagination filters.
Keep results and cursors ordered by recovery `(created_at, id)`. Reuse the workflow-run join and
existing `(run_id, lease_expired_at, created_at, id)` index; no schema change is required.

## Consequences

- Operators can investigate leases that actually expired during an incident across workflow runs.
- Adjacent half-open windows neither overlap nor leave a boundary gap.
- Equivalent timezone offsets produce the same UTC query.
- Results remain ordered by recovery time rather than lease deadline.
- Clients must repeat lease-expiry bounds and other filters while following a cursor.
- Clock skew in the recorded lease deadline can affect interval membership.
- Lease-expiry filtering is not deletion, retention, authorization, or proof of failure time.
