# ADR 074: Filter workflow recovery events by outcome

## Context

Workflow-level recovery history mixes replay-safe requeues with conservative failures. Operators
investigating one class of incident must download both outcomes and filter them locally, even when
following bounded cursor pages.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. Outcome
selection closes a concrete operational gap without inventing them.

## Decision

Add an optional `outcome` parameter to
`GET /v1/workflows/{workflow_id}/recovery-events`. Accept only the persisted `requeued` and `failed`
enum values and apply the predicate before cursor traversal. Preserve chronological ordering,
workflow-scoped cursor validation, opt-in pagination, and the complete-list compatibility response.

Reuse the workflow-run join and existing `(run_id, outcome, created_at, id)` index; no schema change
is required. Invalid outcomes use FastAPI's standard `422` enum validation response.

## Consequences

- Operators can inspect one recovery-decision type across every run of a workflow.
- Filtered histories retain deterministic chronological pagination.
- Clients must repeat the outcome while following a cursor to preserve one logical traversal.
- Cursor ownership remains scoped to the workflow rather than the selected outcome.
- Outcome selection is not authorization, trusted attribution, or retention policy.
