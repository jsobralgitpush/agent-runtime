# ADR 088: Filter workflow runs by idempotency-key presence

## Context

Run creation accepts an optional idempotency key and history supports exact-key recovery, but
operators cannot list or count keyed and unkeyed runs separately. Auditing request-level duplicate
suppression therefore requires loading every run and maintaining external request metadata.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. A
key-presence filter improves operational auditability without inventing those contracts.

## Decision

Add an optional `has_idempotency_key` boolean to
`GET /v1/workflows/{workflow_id}/runs` and its `/summary` endpoint. `true` selects rows whose
idempotency key is not null; `false` selects rows whose key is null. Omitting the parameter preserves
existing behavior.

Compose the predicate with exact key lookup, status selection, creation and completion bounds,
ordering, and pagination. Apply it before summary aggregation. Combining an exact key with
`has_idempotency_key=false` returns an empty result rather than overriding either predicate. Reuse
the existing workflow-scoped idempotency constraint and history indexes; add no migration.

## Consequences

- operators can audit keyed and unkeyed runs without exposing key values;
- summaries show lifecycle status distribution within either population;
- presence proves only that request-level duplicate suppression was requested, not that downstream
  effects are idempotent;
- clients must repeat the same presence filter while following a cursor;
- future tenant authorization must scope workflow, cursor, list, and summary access first.
