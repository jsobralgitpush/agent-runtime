# ADR 094: Report run input keys during workflow validation

## Status

Accepted

## Context

Validation previews the step plan and required extensions, but clients building a run request
still need to parse templates to know which keys belong in `inputs`. That duplicates resolver
rules, especially for nested values and references embedded in text.

The roadmap's encrypted credentials item remains blocked on defining tenant ownership,
authorization, and key rotation. This change addresses workflow usability without changing those
security boundaries.

## Decision

Add `required_input_keys` to successful draft and persisted workflow validation responses. Scan
the values in each step input using the resolver's existing reference pattern. Return a sorted,
deduplicated list of top-level run input keys, or an empty list when none are referenced. Include
approval step inputs, but skip object keys and the `steps` and `runtime` namespaces, which do not
read from the run input object.

## Consequences

Authoring clients can build run forms without implementing template parsing. The manifest reports
names only: it does not infer types, return prompts or values, validate individual run payloads,
or change execution. It describes references in the definition, not which steps a particular run
will reach.
