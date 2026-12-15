# ADR 085: Selectable workflow catalog sort order

- Status: accepted
- Date: 2026-12-15

## Context

The workflow catalog always returns newest definitions first. That is useful for recent operational
activity, but consumers that audit or migrate definitions chronologically must fetch every page and
reverse the complete result locally. The remaining roadmap item for encrypted tenant credentials
depends on tenancy, authorization, ownership, and key-rotation contracts that the project has not
defined, so implementing it piecemeal would create a misleading security boundary.

## Decision

Accept `order=asc|desc` on `GET /v1/workflows`, defaulting to `desc` for compatibility. Both modes
order by `(created_at, id)`. Cursor predicates reverse both the timestamp comparison and ID
tie-breaker so pagination is exclusive and deterministic even when timestamps are equal. The option
composes with every existing catalog predicate, and clients must repeat it on subsequent pages.

No migration is needed because the existing `(created_at, id)` index supports either traversal.

## Consequences

- chronological consumers can stream the catalog without buffering and reversing every row;
- existing callers keep newest-first responses;
- invalid order values fail request validation;
- cursors remain navigation tokens, not authorization capabilities or immutable snapshots;
- concurrent catalog writes can affect later pages or a fresh traversal;
- future tenant ownership must scope cursor lookup and page selection before either order is exposed
  in a multi-tenant service.
