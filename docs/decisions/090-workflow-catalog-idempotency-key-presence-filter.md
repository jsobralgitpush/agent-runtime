# ADR 090: Filter workflow catalog by creation-key presence

## Status

Accepted

## Context

Workflow creation supports an optional idempotency key, and exact-key lookup can recover a lost
creation response. Operators still cannot list or count definitions created with and without that
request-level duplicate suppression. Auditing adoption therefore requires external request records
or direct database access.

The remaining explicit roadmap item, encrypted tenant credentials, is still blocked by undefined
tenancy, authentication and authorization, credential ownership, and key-rotation contracts.
Creation-key presence improves operational auditability without inventing those security boundaries.

## Decision

Add an optional `has_idempotency_key` query parameter to `GET /v1/workflows` and
`GET /v1/workflows/summary`.

- `true` selects workflows whose creation idempotency key is non-null.
- `false` selects workflows whose creation idempotency key is null.
- Apply the predicate before pagination or summary aggregation.
- Compose it with exact-key lookup and every other catalog predicate.
- Treat an exact key plus `has_idempotency_key=false` as a valid contradictory query that returns
  no rows.
- Preserve existing behavior when the parameter is omitted.
- Never include key values in catalog list or summary responses.
- Add no separate presence index; reuse the catalog scan selected by the existing predicates.

## Consequences

Operators can measure adoption of workflow-creation duplicate suppression and identify definitions
created without it. List and summary endpoints share the same structural presence contract.

Presence does not prove that downstream provider or tool effects are idempotent, and summaries are
point-in-time operational metadata rather than audit records. Future multi-tenant deployments must
apply ownership before the predicate and use tenant-scoped uniqueness. A dedicated low-selectivity
presence index is intentionally omitted.
