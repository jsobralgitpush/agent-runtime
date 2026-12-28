# ADR 098: Check evaluation inputs without running cases

## Status

Accepted

## Context

The JSONL runner creates a durable run per case. A dataset missing a referenced input key can
therefore consume provider time or leave failed runs while the author learns which cases to fix.
The saved-workflow validation endpoint already exposes the keys read by step templates.
Encrypted credentials remain on the roadmap pending tenancy, authorization, and key management.

## Decision

Add `agent-evaluate --check-inputs`. Load the normal JSONL dataset, fetch the required-input
manifest once, and compare it against each case's top-level keys without sending any case values.
Report the required keys and missing keys in JSON, with cases in dataset order. Use exit status
0 for complete coverage, 1 for missing keys, and 2 for a dataset, network, or API-contract error.
Do not fall back to creating runs if validation is unavailable.

## Consequences

Authors and CI can check input coverage before running a full evaluation. This needs a runtime
supporting the saved-workflow input manifest, checks presence only (including null values), and
inherits the endpoint's registry preflight. It does not test output expectations, ensure that
the workflow can execute, or change default evaluation behavior.
