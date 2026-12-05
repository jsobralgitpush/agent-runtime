# ADR 075: Filter workflow recovery events by expired worker

## Context

Workflow-level recovery history can select one recovery outcome, but operators investigating a
particular worker must still download decisions from every worker and filter them locally. This is
especially wasteful across bounded cursor pages.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. Exact
worker selection closes a concrete operational gap without inventing those security contracts.

## Decision

Add an optional `expired_lease_owner` parameter to
`GET /v1/workflows/{workflow_id}/recovery-events`. Match persisted worker labels exactly and
case-sensitively, validate labels from 1 to 255 characters, and apply the predicate before cursor
traversal. The filter composes with outcome selection and opt-in pagination while preserving the
complete-list compatibility response.

Reuse the workflow-run join and existing `(run_id, expired_lease_owner, created_at, id)` index; no
schema change is required. Null owners do not match a named worker.

## Consequences

- Operators can inspect one worker's recovery decisions across every run of a workflow.
- Worker and outcome selectors retain deterministic chronological pagination.
- Clients must repeat both filters while following a cursor to preserve one logical traversal.
- Cursor ownership remains scoped to the workflow rather than the selected worker.
- Worker identifiers are deployment-provided operational labels, not authenticated attribution.
- Future tenant authorization must scope the workflow before returning filtered history.
