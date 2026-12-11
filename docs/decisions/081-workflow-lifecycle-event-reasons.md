# ADR 081: Record optional workflow lifecycle reasons

## Context

Workflow lifecycle events record what changed and when, but an operator cannot preserve why a
workflow was archived or restored. That context is useful during incident review and when deciding
whether a retired definition should be reactivated.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. Adding
optional lifecycle context closes a concrete operational gap without inventing those contracts.

## Decision

Allow archive and restore requests to include an optional JSON `reason`. Validate supplied reasons
as 1 to 1000 characters and persist the value on the immutable lifecycle event in the same
transaction as the state change. Keep the column nullable so body-less requests and existing rows
remain compatible.

An idempotent no-op does not append an event and therefore ignores any supplied reason. The reason
is caller-provided operational context; it is not a trusted actor identity or authorization record.

## Consequences

- Operators can explain lifecycle changes without maintaining a separate annotation store.
- Existing clients may continue sending archive and restore requests without bodies.
- Historical events and transitions without a reason return `null`.
- Failed requests and idempotent no-ops never append or mutate event history.
- Clients must not put credentials or other secrets in the free-form reason.
- Authentication and tenant ownership remain necessary before this history can become a security
  audit trail.
