# ADR 083: Search workflow lifecycle reasons

## Context

Workflow lifecycle history can distinguish annotated from unannotated transitions, but operators
still need to fetch every annotated event to find a known incident, rollout, or retirement term.
This becomes wasteful as a workflow accumulates lifecycle changes.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. Reason
search closes a concrete operational query gap without inventing those contracts.

## Decision

Add an optional `reason_contains` query parameter to workflow lifecycle event listing and summary
endpoints. Match case-insensitive substrings and automatically escape SQL `%` and `_` wildcard
characters so caller text is interpreted literally. Apply the predicate before cursor traversal or
aggregation, allowing it to compose with reason presence, action, time, order, and pagination.

Require 1 to 1000 characters. Reuse the workflow-scoped chronological indexes rather than adding a
reason index: a contains search has a leading wildcard and cannot use a conventional B-tree index.

## Consequences

- Operators can locate transitions by operational language without client-side full-history scans.
- Search casing does not need to match the stored reason.
- SQL wildcard characters in user input do not broaden results.
- Existing clients and omitted-filter responses remain unchanged.
- Search scans the selected workflow's lifecycle rows and may need a dedicated search strategy for
  unusually large histories.
- Reason text remains untrusted context, not authenticated attribution or authorization.
