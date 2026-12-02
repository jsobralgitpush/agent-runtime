# ADR 072: List recovery events across workflow runs

## Context

Workflow-level recovery summaries reveal aggregate requeue and failure counts, but operators cannot
inspect the underlying decisions without discovering every run and querying each run separately.
That makes a workflow-wide reliability signal difficult to investigate.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. A
read-only workflow recovery history closes a concrete operational gap without inventing them.

## Decision

Add `GET /v1/workflows/{workflow_id}/recovery-events`. Join recovery events to workflow runs, scope
the query by workflow ID, and return the existing recovery-event representation including `run_id`.
Order events chronologically by `(created_at, id)` across all runs and return `404` when the workflow
does not exist. Empty workflows return an empty list.

Reuse the existing workflow-run and event-run indexes; no schema change is required. Keep this first
slice unfiltered and unpaginated, matching the original run-level history delivery before its
bounded traversal was added.

## Consequences

- Operators can move from workflow-wide recovery totals to the underlying immutable decisions.
- Every event identifies the run that should be inspected next.
- Events from other workflows remain excluded even when timestamps overlap.
- Equal recovery timestamps have deterministic event-ID ordering.
- Large workflow histories remain an unbounded response until explicit pagination is added.
- Future tenant authorization must scope the workflow before returning its recovery history.
