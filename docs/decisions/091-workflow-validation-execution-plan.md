# ADR 091: Return the execution plan from workflow validation

## Status

Accepted

## Context

Workflow definitions already produce a deterministic topological order, bounded dependency-ready
batches, and one output step before persistence. The validation endpoint applies those checks but
returns only `{"valid": true}`. Authoring clients and CI can therefore confirm acceptance without
seeing how declaration order, dependencies, parallelism bounds, and approval gates shape execution.

The remaining explicit roadmap item, encrypted tenant credentials, is still blocked by undefined
tenancy, authentication and authorization, credential ownership, and key-rotation contracts. A
read-only plan preview improves workflow authoring without inventing those security boundaries.

## Decision

Extend the successful `POST /v1/workflows/validate` response with:

- `execution_order`: step keys in stable topological order;
- `execution_batches`: dependency-ready step-key waves bounded by `max_parallel_steps`, with human
  approval gates isolated in exclusive waves; and
- `output_step`: the step key whose output becomes the workflow result.

Build the response with the same `WorkflowDefinition.execution_steps`, `execution_batches`, and
`output_step` methods used by structural validation and execution. Preserve `valid: true` for
existing clients. Return step keys only; do not echo inputs, prompts, provider configuration, or
tool configuration.

## Consequences

Authoring clients and CI can explain a valid DAG before persistence and detect unexpected ordering,
parallelism, approval boundaries, or terminal-output selection. The preview remains deterministic
for the submitted definition and adds no database or provider dependency.

The response is structural, not an execution dry-run. It does not predict duration, retries,
provider fallback, worker capacity, budgets, external side effects, or later registry changes.
Deployments must apply the same authentication, rate limits, and payload limits as workflow
creation.
