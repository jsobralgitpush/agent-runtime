# ADR 082: Filter workflow lifecycle history by reason presence

## Context

Workflow lifecycle events can now carry optional operational reasons, but operators cannot isolate
annotated transitions or find transitions that lack that context. Fetching the complete history and
filtering client-side becomes inefficient once a workflow has a long lifecycle.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. A
reason-presence filter closes a concrete operational query gap without inventing those contracts.

## Decision

Add an optional `has_reason` boolean to workflow lifecycle event listing and summary endpoints.
`true` applies `reason IS NOT NULL`, `false` applies `reason IS NULL`, and omission preserves the
existing response. Apply the predicate before cursor traversal and aggregation so it composes with
action, time, order, and pagination filters.

Reuse the workflow-scoped chronological indexes. Do not add an index over free-form reason text;
the workflow predicate bounds the history, while reason presence is expected to have low
selectivity.

## Consequences

- Operators can inspect annotated transitions and measure missing context server-side.
- Existing clients and unfiltered responses remain unchanged.
- Filtered pages remain deterministic through the existing `(created_at, id)` order.
- Clients must repeat `has_reason` and every other filter while following a cursor.
- A null reason does not distinguish historical rows from intentional body-less transitions.
- Presence is not validation, authenticated attribution, authorization, or a retention boundary.
