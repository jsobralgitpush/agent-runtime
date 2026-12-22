# ADR 092: Return extension requirements from workflow validation

## Status

Accepted

## Context

Workflow validation already collects every primary and fallback provider plus every tool name to
reject unknown extensions before persistence. When a draft is valid, that deterministic set is
discarded. Authoring clients and CI can confirm local acceptance but cannot retain a compact
manifest for comparing API and worker deployments without parsing workflow internals themselves.

The remaining explicit roadmap item, encrypted tenant credentials, is still blocked by undefined
tenancy, authentication and authorization, credential ownership, and key-rotation contracts. A
names-only extension manifest improves deployment checks without inventing those security
boundaries.

## Decision

Extend the successful `POST /v1/workflows/validate` response with:

- `required_providers`: sorted, unique primary and fallback provider names, including the implicit
  `fake` default when an LLM step omits its provider; and
- `required_tools`: sorted, unique tool names.

Return the same sets computed by registry preflight after all names are known to the API process.
Keep unknown-name behavior unchanged. Expose names only; do not return credentials, endpoints,
models, adapter objects, tool callables, or configuration origins.

## Consequences

Authoring clients and CI receive a stable, compact deployment manifest without duplicating parsing
rules for default and fallback providers. Repeated requirements across steps are deduplicated and
deterministically ordered.

The manifest proves compatibility only with the API process at validation time. It is not a
provider health check, credential audit, authorization decision, or guarantee that worker
registries match. Deployments must compare manifests under authenticated operational controls and
avoid exposing registry drift across tenant boundaries.
