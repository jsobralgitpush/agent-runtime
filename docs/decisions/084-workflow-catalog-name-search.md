# ADR 084: Search the workflow catalog by name

## Context

The workflow catalog supports exact, case-sensitive name lookup. Operators who remember only part
of a workflow label, or not its casing, must fetch the entire catalog and filter client-side. That
becomes wasteful as the number of definitions grows.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. Partial
name search closes a concrete catalog-discovery gap without inventing those contracts.

## Decision

Add an optional `name_contains` parameter to workflow catalog listing and summary endpoints. Match
case-insensitive substrings and automatically escape SQL `%` and `_` wildcard characters so caller
text is interpreted literally. Require 1 to 120 characters and allow the predicate to compose with
exact name, idempotency key, archive state, time bounds, and cursor pagination.

Keep the exact `name` filter unchanged. Reuse the existing catalog indexes for ordering and other
predicates rather than adding a name index that a leading-wildcard contains search cannot use.

## Consequences

- Operators can discover workflows from partial labels without loading the complete catalog.
- Search casing does not need to match the stored name.
- SQL wildcard characters in user input do not broaden results.
- Existing exact-name clients and omitted-filter responses remain unchanged.
- Partial search scans the selected catalog and may need a dedicated search strategy at larger
  tenant-specific scale.
- Workflow names remain untrusted labels, not identifiers or authorization capabilities.
