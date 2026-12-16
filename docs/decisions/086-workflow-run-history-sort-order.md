# ADR 086: Select workflow run history order

## Context

Workflow run history supports status filters, creation and completion windows, exact idempotency-key
lookup, and bounded pages, but it always starts with the newest run. Consumers that replay an audit
timeline or export runs chronologically must fetch every page and reverse the complete result.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts.
Chronological traversal closes a concrete operational query gap without inventing those contracts.

## Decision

Add an `order` parameter to `GET /v1/workflows/{workflow_id}/runs`, accepting `asc` and `desc`. Keep
`desc` as the default for backward compatibility. Reverse both the run timestamp comparison and
run-ID tie-breaker when ascending order is selected, and emit the last run returned as the next
cursor in either direction.

The selected order composes with status, idempotency-key, creation-time, completion-time, and cursor
filters. Invalid values use FastAPI's standard `422` literal validation response. Reuse the existing
indexes; no schema change is required.

## Consequences

- chronological consumers can stream runs without buffering and reversing the full history;
- newest-first clients retain their existing response and cursor behavior;
- equal timestamps remain deterministic in both directions through the run ID;
- clients must repeat the same order and filters while following a cursor;
- directional traversal is not an immutable snapshot, so concurrent runs can affect later pages or
  a new traversal;
- cursor ownership remains scoped to the workflow rather than the selected order or filters.
