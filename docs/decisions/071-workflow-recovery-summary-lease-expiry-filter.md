# ADR 071: Filter workflow recovery summaries by lease expiry

## Context

Workflow-level recovery summaries can select a worker and recovery-processing window, but they
cannot aggregate outcomes by the original lease deadline. Operators investigating an incident must
therefore query every run separately or count a downloaded event history.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. A
workflow-wide lease-expiry filter closes a concrete operational gap without inventing them.

## Decision

Add optional `lease_expired_from` and `lease_expired_before` parameters to
`GET /v1/workflows/{workflow_id}/recovery-events/summary`. Reuse the run-level summary's
timezone-aware, half-open interval, UTC normalization, and stable validation behavior. Apply the
lease-expiry predicates together with exact expired-owner and recovery-time predicates before
grouping by outcome.

Reuse the workflow-run join and `(run_id, lease_expired_at, created_at, id)` index introduced by
migration `0018`; no schema change is required. Preserve explicit `requeued` and `failed` zeroes
when no event matches.

## Consequences

- Operators can retrieve workflow-wide outcome totals for the actual lease-deadline window.
- Workflow and run summaries share the same lease-expiry interval contract.
- Lease-expiry, recovery-time, and expired-owner selectors compose across all workflow runs.
- Foreign workflows remain excluded even when their lease deadlines fall inside the same window.
- Clock skew in stored lease deadlines can affect interval membership.
- Aggregates reflect committed rows at query time rather than a reporting snapshot.
