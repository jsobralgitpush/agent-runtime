# ADR 087: Filter workflow catalog by description presence

## Context

Workflow descriptions are optional. Operators reviewing a catalog cannot efficiently distinguish
definitions that carry operational context from definitions whose description is absent without
loading and inspecting every workflow. Catalog summaries likewise cannot quantify that gap.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. A
description-presence filter improves catalog governance without inventing those contracts.

## Decision

Add an optional `has_description` boolean to `GET /v1/workflows` and
`GET /v1/workflows/summary`. `true` selects rows whose description is not null; `false` selects rows
whose description is null. Omitting the parameter preserves existing behavior. A stored empty string
is present under this structural contract.

Compose the predicate with exact and partial name, idempotency key, archive state, time bounds,
ordering, and pagination. Apply it before summary aggregation. Do not add an index for a
low-selectivity null-presence predicate; reuse the catalog scan bounded by the other filters.

## Consequences

- operators can find definitions missing an optional description and measure their archive state;
- existing clients and response shapes remain unchanged when the filter is omitted;
- presence does not prove that a description is useful, current, or safe to display;
- clients must repeat the filter while following a cursor;
- future tenant authorization must scope catalog and cursor access before applying the predicate.
