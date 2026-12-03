# ADR 073: Paginate workflow recovery events

## Context

Workflow-level recovery history returns every event across all runs. That compatibility response is
convenient for small histories but can grow without a request-level bound. Offset pagination would
also become slower on deep histories and can skip or duplicate rows when new events arrive.

The remaining explicit roadmap item, encrypted tenant credentials, remains blocked by undefined
tenancy, authentication, authorization, credential ownership, and key-rotation contracts. Bounded
recovery history closes a concrete operational gap without inventing them.

## Decision

Add optional `limit` and `cursor` parameters to
`GET /v1/workflows/{workflow_id}/recovery-events`. A limit from 1 to 100 enables keyset pagination
ordered by `(created_at, id)` ascending. Fetch one extra event and emit the last returned ID in
`X-Next-Cursor` only when another page exists. Omitting `limit` preserves the complete-list response.

Require `limit` whenever `cursor` is supplied. Reject unknown cursors and events belonging to a
different workflow with stable `422` errors. Reuse the workflow-run join and existing indexes; no
schema change is required.

## Consequences

- Operators can traverse large workflow recovery histories with bounded responses.
- New events append after existing cursors and do not disturb previously traversed rows.
- Equal timestamps remain deterministic because event ID is the secondary key.
- Existing clients continue receiving the complete list unless they opt in.
- Clients must keep the same workflow while following a cursor.
- Cursors are navigation tokens, not authorization credentials; future tenant checks must scope
  both workflow and cursor lookup.
