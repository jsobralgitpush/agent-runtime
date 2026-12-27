# ADR 097: Warn about unknown runtime context references

## Status

Accepted

## Context

Draft and saved workflow validation can find missing run inputs and unavailable step outputs,
but a typo such as `${runtime.runID}` still passes those checks and can surface only once the
engine reaches the affected step. The engine provides a fixed set of runtime context keys.
Encrypted credentials remain a separate roadmap item pending tenancy, authorization, and key
management decisions.

## Decision

Extend the existing template scan with `unknown_runtime_references`. Return the consuming
`step_key` and misspelled or unsupported `runtime_key` once per pair, in execution-batch and
consumer order, then sorted by runtime key. Return an empty array if there are no warnings.
Use the same key definitions for validation and the runtime context.

## Consequences

Clients can flag typos before running a workflow without reading or exposing any concrete
context values. Diagnostics are advisory and do not change existing validation success,
creation, or execution behavior. Strings that do not match the existing template grammar are
not diagnosed by this check.
