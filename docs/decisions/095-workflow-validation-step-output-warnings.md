# ADR 095: Warn about step outputs unavailable during workflow validation

## Status

Accepted

## Context

Draft and persisted validation report the execution plan and required inputs. A typo in a step
output reference, or a reference to an output in the same or a later batch, can still fail only
when the engine resolves the input, after earlier steps may have run.

Encrypted credentials remain blocked on tenant ownership, authorization, and key management.
Template diagnostics address a separate workflow-authoring gap without changing those boundaries.

## Decision

Report `unavailable_step_outputs` from both validation routes. Reuse the runtime reference
pattern and the batch plan to find references to step outputs unavailable when the consumer's
batch starts in a fresh run. Report consumer and referenced keys only. Emit one entry per pair,
following batch and consumer order, then referenced key order. Return an empty list if no
reference triggers a warning.

Keep these diagnostics advisory. They do not change creation, restore, run execution, or the
meaning of `valid`, which still reflects the structural and registry checks.

## Consequences

Clients can surface actionable diagnostics without executing a draft or interpreting its plan.
The warnings do not resolve values, assess output types, or simulate retries and resumptions.
An output from any earlier batch remains available under current scheduling rules, even if the
consumer does not explicitly depend on its producer; no implicit dependencies are added.
