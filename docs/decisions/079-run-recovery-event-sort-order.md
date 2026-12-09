# ADR 079: Select workflow run recovery event order

## Context

Run-level recovery history supports filtering and bounded pages, but it always starts with the
oldest decision. Operators investigating the latest failure of one known run must traverse every
prior recovery page before reaching the events most likely to matter. Workflow-level recovery
history already supports reverse traversal, leaving the more focused run endpoint inconsistent.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. Reverse
chronological traversal closes a concrete operational query gap without inventing those contracts.

## Decision

Add an `order` parameter to `GET /v1/runs/{run_id}/recovery-events`, accepting `asc` and `desc`.
Keep `asc` as the default for backward compatibility. Reverse both the recovery timestamp
comparison and event-ID tie-breaker when `desc` is selected, and emit the last event returned as the
next cursor in either direction.

The selected order composes with outcome, expired-owner, recovery-time, lease-expiry, and pagination
filters. Invalid values use FastAPI's standard `422` literal validation response. Reuse the existing
indexes; no schema change is required.

## Consequences

- Operators can begin inspection of one run with its newest recovery decisions.
- Ascending clients retain their existing response and cursor behavior.
- Equal timestamps remain deterministic in both directions through the event ID.
- Clients must repeat the same order and filters while following a cursor.
- Directional traversal is not an immutable snapshot; concurrent inserts may appear in later pages
  or in a new traversal.
- Cursor ownership remains scoped to the run rather than the selected order or filters.
