# ADR 089: Search workflow descriptions in the catalog

## Status

Accepted

## Context

Workflow names are short labels, while optional descriptions carry the operational context that
often distinguishes otherwise similar definitions. The catalog can search names and select rows by
description presence, but callers cannot find definitions by that context without downloading and
scanning every description. Catalog summaries cannot count those matches either.

The remaining explicit roadmap item, encrypted tenant credentials, is still blocked by undefined
tenancy, authentication and authorization, credential ownership, and key-rotation contracts. A
bounded description-search contract improves catalog discovery without inventing those security
boundaries.

## Decision

Add an optional `description_contains` query parameter to `GET /v1/workflows` and
`GET /v1/workflows/summary`.

- Accept between 1 and 1000 characters, matching the stored description limit.
- Match case-insensitive substrings and escape SQL `%` and `_` wildcard input.
- Apply the predicate before pagination or summary aggregation.
- Compose it with name, description-presence, creation-key, archive-state, and time predicates.
- Treat `description_contains` plus `has_description=false` as a valid contradictory query that
  returns no rows.
- Preserve existing behavior when the parameter is omitted.
- Add no conventional B-tree index because a leading-wildcard substring predicate cannot use it.

## Consequences

Operators can discover and count workflows by operational context without transferring every
definition. The list and summary endpoints share one search contract, including literal wildcard
handling.

The predicate is an unindexed scan over the catalog selected by other filters. Deployments must
apply tenant ownership before searching, monitor latency as catalogs grow, and consider a dedicated
search index if needed. Descriptions remain untrusted text and must not contain secrets; wildcard
escaping is query correctness, not an authorization or confidentiality boundary.
