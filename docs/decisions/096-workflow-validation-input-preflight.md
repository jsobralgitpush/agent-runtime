# ADR 096: Check proposed run inputs during workflow validation

## Status

Accepted

## Context

Validation lists the run input keys a definition references, but clients still need to compare
that list with their proposed run request. A missing key can otherwise surface only during
execution, after earlier steps have run.

Encrypted credentials remain on the roadmap, pending tenant ownership, authorization, and key
management decisions. This preflight addresses a separate workflow-authoring gap.

## Decision

Accept an optional top-level `inputs` object during draft validation and an optional run-create
payload during saved-workflow validation. Compare the supplied top-level keys with
`required_input_keys` and return sorted `missing_input_keys` (including an empty list if there
are no omissions). An omitted or null draft inputs object, or a bodyless/null saved-workflow
request, leaves the existing response unchanged. An explicitly empty inputs object is checked.

Only key presence matters: a present null or falsey value is not missing, and extra keys are
allowed. The comparison is advisory, so it does not change the `valid` flag, execute steps,
create a run, or persist or return supplied values.

## Consequences

Clients can preflight a concrete request before creating a run, including for a saved archived
workflow. The check cannot infer value types, predict which steps a run reaches, or guarantee
successful execution. It leaves run creation and template resolution unchanged.
