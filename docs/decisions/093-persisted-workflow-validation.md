# ADR 093: Revalidate persisted workflows without mutation

## Status

Accepted

## Context

Draft validation reports the deterministic execution plan and proves that referenced providers and
tools exist in the API process. A persisted definition can outlive that registry configuration.
Today, clients discover such drift only while restoring an archived workflow or starting work, and
they must resubmit an entire creation payload to inspect the plan again.

The remaining explicit roadmap item, encrypted tenant credentials, is still blocked by undefined
tenancy, authentication and authorization, credential ownership, and key-rotation contracts. A
read-only compatibility check improves operations without inventing those security boundaries.

## Decision

Add `POST /v1/workflows/{workflow_id}/validate` for active and archived workflows. Load the stored,
immutable definition and pass it through the same structural planning and current API-process
provider/tool registry preflight as draft validation. Return the existing
`WorkflowValidationRead` contract, including the execution plan and extension manifest.

Do not lock or update the workflow, change archive state, append lifecycle events, contact
providers, or invoke tools. Return the existing workflow `404` and unknown-extension `422`
responses so clients can reuse established error handling.

## Consequences

Operators can detect registry drift and inspect a persisted plan before restoration or deployment
without mutating catalog history. Active and archived workflows have identical validation
semantics, and draft and persisted validation share one response builder.

The result is a point-in-time API-process preflight. Registry configuration can change immediately
afterward, workers can differ from the API, and a successful response is not a provider health,
credential, authorization, or execution guarantee. Multi-tenant deployments must protect the
endpoint with the workflow read boundary because extension names and validation failures reveal
deployment metadata.
