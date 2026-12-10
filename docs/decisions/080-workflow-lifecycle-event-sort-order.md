# ADR 080: Select workflow lifecycle event order

## Context

Workflow lifecycle history supports action filtering, time bounds, and bounded pages, but it always
starts with the oldest transition. Operators investigating a recent archive or restore must traverse
every prior page before reaching the events most likely to matter.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. Reverse
chronological traversal closes a concrete operational query gap without inventing those contracts.

## Decision

Add an `order` parameter to `GET /v1/workflows/{workflow_id}/lifecycle-events`, accepting `asc` and
`desc`. Keep `asc` as the default for backward compatibility. Reverse both the transition timestamp
comparison and event-ID tie-breaker when `desc` is selected, and emit the last event returned as the
next cursor in either direction.

The selected order composes with action, time, and pagination filters. Invalid values use FastAPI's
standard `422` literal validation response. Reuse the existing indexes; no schema change is required.

## Consequences

- Operators can begin lifecycle inspection with the newest transitions.
- Ascending clients retain their existing response and cursor behavior.
- Equal timestamps remain deterministic in both directions through the event ID.
- Clients must repeat the same order and filters while following a cursor.
- Directional traversal is not an immutable snapshot; concurrent transitions may appear in later
  pages or in a new traversal.
- Cursor ownership remains scoped to the workflow rather than the selected order or filters.
