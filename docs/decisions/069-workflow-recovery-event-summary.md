# ADR 069: Summarize recovery events across workflow runs

## Context

Recovery summaries are scoped to one run. An operator assessing whether a workflow repeatedly
loses worker leases must enumerate its runs and combine their summaries client-side. That adds
requests, race windows, and application logic for a workflow-level reliability question.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. A
workflow-level aggregate closes a concrete operational gap without inventing those contracts.

## Decision

Add `GET /v1/workflows/{workflow_id}/recovery-events/summary`. Return the workflow ID, total
recovery decisions, and explicit `requeued` and `failed` counts. Accept optional timezone-aware
`created_from` and `created_before` bounds over recovery creation time using the existing half-open
interval and UTC-normalization rules.

Join recovery events to workflow runs, scope by `workflow_id`, and execute one grouped count by
outcome without materializing either history. Reuse the existing workflow-run and event-run
indexes; no schema migration is required.

## Consequences

- Operators can retrieve workflow-wide recovery totals with one request.
- Totals include every run belonging to the workflow and exclude other workflows.
- Recovery-time bounds allow adjacent incident windows without overlap.
- Both outcome keys remain present for workflows or windows with no recovery events.
- The aggregate reflects committed rows at query time rather than a reporting snapshot.
- Unbounded totals can become more expensive as a workflow's run history grows.
