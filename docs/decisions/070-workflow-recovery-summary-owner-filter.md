# ADR 070: Filter workflow recovery summaries by expired worker

## Context

Workflow-level recovery summaries aggregate every worker across all runs. An operator investigating
whether one worker repeatedly loses leases must still fetch individual run histories or combine
per-run summaries. That defeats the purpose of the workflow-level aggregate for a common diagnosis.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. An exact
worker filter closes a concrete operational gap without inventing those contracts.

## Decision

Add an optional `expired_lease_owner` query parameter to
`GET /v1/workflows/{workflow_id}/recovery-events/summary`. Match persisted identifiers exactly and
case-sensitively, reject empty and overlong identifiers, and apply the predicate before grouping by
outcome. Compose it with the existing recovery-time bounds.

Reuse the workflow-run join and `(run_id, expired_lease_owner, created_at, id)` index introduced by
migration `0017`; no schema change is required. Preserve explicit outcome zeroes when no event
matches.

## Consequences

- Operators can measure one worker's requeues and failures across all runs of a workflow.
- Workflow and run summary owner filters share the same exact-match contract.
- Foreign workflows remain excluded even when they use the same worker identifier.
- The response stays stable for unknown and case-different worker IDs.
- Worker identifiers remain operational labels, not trusted attribution or authorization.
