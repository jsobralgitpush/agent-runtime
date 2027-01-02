# Architecture

## Goals

Agent Runtime v0.1 provides the smallest end-to-end slice of a durable AI workflow system: validated workflow definitions, sequential execution, persistent run history, failure policies, and telemetry. It favors explicit interfaces and inspectable code over a broad feature set.

## Execution lifecycle

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant Store as PostgreSQL
    participant Engine
    participant Target as Provider or tool
    Client->>API: POST workflow run
    API->>Store: Insert pending run
    API->>Engine: Execute definition
    loop Each executable step
        Engine->>Store: Insert running step
        Engine->>Target: Execute with timeout
        Target-->>Engine: Output and usage
        Engine->>Store: Persist result and telemetry
    end
    Engine->>Store: Complete run
    API-->>Client: Run with step history
```

1. The API validates a workflow definition with Pydantic before persisting it.
2. A client creates a run with inputs and an optional `Idempotency-Key` header.
3. A unique database constraint guarantees one run per workflow and idempotency key, including races.
4. The engine creates a stable topological plan and resolves input references immediately before each step.
5. Each attempt runs under `asyncio.wait_for`; retry delay grows exponentially.
6. State and telemetry are committed around execution boundaries so a failure remains inspectable.
7. The terminal step output becomes the workflow output.

An approval step replaces the target call with a durable boundary: the engine stores its resolved
review context, changes the step and run to `waiting`, and returns. A later approve decision is
stored as the step output before the same engine reconstructs prior outputs and resumes. Rejection
terminalizes the step and run without executing descendants.

Approval can resume immediately in the API process or, with `Prefer: respond-async`, transition the
run back to `pending` and return `202 Accepted`. The normal worker claim path then leases the run and
invokes the same resume-aware engine. Queueing the continuation is an explicit client choice so the
existing synchronous API remains backward compatible.

## Components

### API

`app/api.py` owns HTTP behavior only: validation, resource lookup, idempotent creation, and response serialization. It does not know provider-specific details.

Workflow creation optionally accepts an `Idempotency-Key`. A unique database index makes the first
committed request authoritative across API processes. Replays return the original workflow only
when name, description, and normalized definition match; a different payload receives the stable
`409 idempotency_key_reused` response. Extension preflight is skipped for valid replays so a later
process-configuration change cannot make an already committed request non-repeatable.

`GET /v1/health` is dependency-free process liveness. `GET /v1/ready` performs a minimal database
round trip and returns a sanitized `503 database_unavailable` response when persistence cannot be
reached. Readiness deliberately avoids provider calls and worker coordination, keeping probe cost
and external side effects bounded.

Workflow catalog listing accepts an optional exact, case-sensitive `name` filter. It reuses the
existing workflow-name index and returns every match because display names are intentionally not
unique. An optional `name_contains` filter performs a case-insensitive substring match with escaped
wildcard characters. It composes with exact name and other catalog predicates, but deliberately
scans the selected catalog because a leading wildcard cannot use the conventional name B-tree.
An optional `description_contains` filter performs the same escaped, case-insensitive substring
match against stored descriptions. It naturally excludes null descriptions, composes with the
presence predicate, and deliberately scans the selected catalog because a leading wildcard cannot
use a conventional B-tree.
An optional exact `idempotency_key` filter reuses the database-enforced unique index and
returns at most one workflow, allowing a client to recover a lost creation response without
resubmitting the definition. An optional description-presence predicate applies `IS NULL` or
`IS NOT NULL` to the nullable description and composes with every catalog predicate. It reuses the
selected catalog scan rather than adding a low-selectivity presence index. An optional `archived`
boolean applies the same null checks to the archive timestamp. The archive-state index bounds those
catalog scans.
Optional keyset pagination orders the catalog by `(created_at, id)` descending by default and
returns the next exclusive workflow-ID cursor in an HTTP header. Callers may choose ascending order;
the creation-time predicate and workflow-ID tie-breaker reverse together so equal timestamps remain
deterministic. Pagination composes with these filters and is enabled only when the client supplies
a bounded `limit`; omitting `limit` preserves the original list response.
Creation-time filtering accepts a timezone-aware, half-open `[created_from, created_before)`
interval, normalizes bounds to UTC, and applies them before cursor traversal. SQLite normalizes
timestamp comparisons with `julianday`; PostgreSQL keeps native indexed comparisons. The existing
`(created_at, id)` index serves time-bounded ordering without another migration.
Archive-time filtering applies the same timezone-aware half-open interval to `archived_at`. Null
timestamps naturally exclude active workflows, while the existing archive-time index bounds the
scan. Pagination remains ordered by workflow creation time, so archive bounds apply before the
created-time cursor predicate. Creation-key lookup composes with every catalog filter and optional
pagination, although uniqueness means it can never produce a next-page cursor. An optional
creation-key-presence predicate applies `IS NULL` or `IS NOT NULL` to the same nullable column. It
composes with exact lookup—an exact key plus absence returns no rows—and reuses the selected catalog
scan rather than adding a low-selectivity presence index.
Catalog summaries use one grouped count by archive state without materializing workflow definitions.
They always return explicit active and archived zeroes, and the optional exact-name predicate uses
the same semantics and index as catalog listing. Partial-name search applies before the same grouped
count with the listing endpoint's case-insensitive, escaped semantics. Description and creation-key
presence also apply before aggregation. Optional creation-time bounds
reuse the catalog's half-open, timezone-aware interval and SQLite normalization before the grouped
count. Optional archive-time bounds apply the same interval to `archived_at` before aggregation.
Because null archive timestamps cannot match either bound, an archive-bounded summary reports an
explicit active count of zero. Creation time, archive time, exact or partial name, description
search or presence, and creation-key presence compose.

Archiving adds a timestamp to an immutable workflow definition rather than deleting it. The archive
endpoint and run creation both lock the workflow row, establishing a clear boundary under concurrent
requests: a run commits before the archive, or it observes the archived state and is rejected. Runs
already accepted keep executing, and an idempotent retry may still recover its original run. The
catalog and direct lookup continue returning archived workflows with their timestamp.
Restoration takes the same workflow row lock, revalidates the immutable definition's provider and
tool references against the current process registry, and clears only `archived_at`. This creates a
deterministic boundary with run creation: restoration commits first and the run is accepted, or the
run observes archived state and is rejected. Existing run records are never replayed or changed.
Every successful archive or restore transition appends an immutable lifecycle event in the same
database transaction as the state change. Idempotent no-ops and failed validation append nothing.
Callers may attach an optional reason of up to 1000 characters to the transition. The reason is
stored on the new event in that transaction; it is nullable for body-less requests and historical
rows, and a reason supplied to an idempotent no-op is ignored rather than changing prior history.
The event timestamp for archival is identical to `archived_at`, and chronological lookup uses a
workflow-scoped composite index. Optional keyset pagination follows `(created_at, id)` ascending,
fetches one extra row, and returns the last emitted event ID in `X-Next-Cursor`; the compatibility
path without `limit` continues returning the complete history. An optional action predicate selects
only archive or restore transitions and uses `(workflow_id, action, created_at, id)` for bounded,
ordered access. An optional reason-presence predicate uses `IS NULL` or `IS NOT NULL` before cursor
traversal and composes with action, time, and order. The workflow-scoped chronological index still
bounds this query; no separate high-cardinality reason index is added. An optional reason substring
predicate applies a case-insensitive `LIKE` with escaped wildcard characters and composes with the
same filters. It deliberately scans the selected workflow's bounded history because a leading
wildcard cannot use a conventional B-tree reason index. Time filtering accepts a
timezone-aware, half-open `[created_from, created_before)` interval, normalizes bounds to UTC, and
applies them before cursor traversal. Callers may opt into reverse chronological traversal; cursor
predicates and the event-ID tie-breaker reverse with the requested order while ascending order
remains the compatibility default. Existing chronological indexes serve both filtered access paths.
Lifecycle summaries reuse the same optional time and reason-presence predicates and execute one
grouped count by action without loading event payloads. Reason substring predicates are applied
before the same aggregation. The response always includes explicit
zeroes for archive and restore counts, which keeps its shape stable when a window contains only one
action or no events.

Workflow run history uses keyset pagination ordered by `(created_at, id)` descending by default.
Callers may choose ascending order; the creation-time predicate and run-ID tie-breaker reverse
together so equal timestamps remain deterministic. The last run ID in a non-final page is an opaque
cursor: the API reloads that row, verifies that it belongs to the requested workflow, then queries
strictly beyond it in the selected direction. A composite database index on
`(workflow_id, created_at, id)` supports the bounded query without offset scans. Each page eagerly
loads step history so it has the same response contract as direct run lookup.
An optional lifecycle-status set is applied before the keyset boundary. The unfiltered query uses
`(workflow_id, created_at, id)`, while filtered history uses the covering prefix
`(workflow_id, status, created_at, id)`. The cursor itself remains a workflow-scoped ordering
boundary rather than encoding mutable status, so a run transition cannot make its cursor unreadable.
Creation-time filtering uses an immutable half-open `[created_from, created_before)` interval. The
API requires timezone-aware values, normalizes them to UTC, and rejects empty or reversed ranges.
Both status-filtered and unfiltered intervals retain the same indexed keyset access paths.
Completion-time filtering follows the same half-open and timezone rules. It excludes nonterminal
runs through comparisons against nullable `completed_at`; `(workflow_id, completed_at)` bounds the
candidate scan before results retain the endpoint's existing `(created_at, id)` order.
Exact idempotency-key lookup reuses the database-enforced `(workflow_id, idempotency_key)` unique
constraint. An optional key-presence predicate applies `IS NULL` or `IS NOT NULL` and composes with
status, time, order, and cursor filters. It remains a history filter: lookup never creates a run or
invokes the engine. Combining an exact key with `has_idempotency_key=false` naturally returns an
empty page.
The run-summary endpoint performs one workflow-scoped `GROUP BY status` query and returns explicit
zeroes for absent lifecycle states. It reuses the `(workflow_id, status, created_at, id)` index and
does not load run payloads or step telemetry. Optional creation-time bounds reuse the history
endpoint's timezone normalization, half-open interval, and deterministic validation rules before
the aggregate query executes. Completion-time bounds use the same contract and nullable
`completed_at` semantics, so nonterminal runs are excluded whenever either completion bound is
present. Key presence applies before the same grouped count. Combining these predicates computes
their intersection.

An ASGI middleware records Prometheus request counts, duration, and current concurrency. Labels use
the matched route template rather than the request path, so workflow and run IDs cannot create an
unbounded time-series set. The scrape endpoint is excluded from its own metrics.

The engine also records invocation counts and duration by execution mode and resulting status, and
step attempts by step type and result. Worker processes add claim, active-run, and lease-recovery
metrics to the same process-local registry. Since API and worker memory is isolated, a worker can
optionally serve that registry on its own `WORKER_METRICS_PORT`; each process remains an independent
Prometheus scrape target. Queue depth and oldest-pending age are database-backed gauges: the API
refreshes them on each scrape, while metrics-enabled workers refresh them after claims, idle polls,
and active-run heartbeats. Metrics never label workflow IDs, run IDs, step keys, worker IDs, provider
names, prompts, outputs, or exception messages.

When `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` is set, FastAPI instrumentation creates HTTP server spans
and exports them in batches over OTLP/HTTP. Synchronous `workflow.run` spans inherit that request
context. For a deferred run, the API stores only the current W3C `traceparent` and `tracestate`; the
worker extracts that context before creating `workflow.run`, preserving the trace across the
database queue. A deferred approval continuation replaces the stored context so it follows the
decision request. Every `workflow.step` span is a child of its run span. The engine adds identifiers,
execution mode, status, step type, attempt count, and selected provider, but never adds inputs,
prompts, outputs, credentials, baggage, or error messages. Invalid or missing persisted context is
ignored. With no endpoint, the runtime does not install a tracer provider, exporter, or background
processor.

### Domain and persistence

`Workflow` stores the immutable definition used for new runs plus its optional archive timestamp. `WorkflowRun` stores lifecycle state and final output. `StepRun` is both the audit trail and the unit of observability, including attempt count, latency, tokens, cost, and error.

### Execution engine

`WorkflowEngine` is an application service rather than a web concern. It accepts a database session, run, and validated definition, so it can later be invoked by a queue worker without changing the workflow semantics.

Definitions can declare dependency edges between steps. Validation rejects unknown, duplicate,
self-referential, and cyclic edges, and dependency-aware definitions must converge on one terminal
step that supplies the run output. The planner uses declaration order as a deterministic tie-breaker
for simultaneously ready nodes. By default the engine remains serial; `max_parallel_steps` can opt
into bounded waves of concurrent provider and tool calls.

Parallel tasks never access the SQLAlchemy session. The engine persists the wave's running records,
launches external calls, waits for every sibling, verifies an active worker lease when applicable,
and commits all terminal step states through the owning coroutine. A branch failure prevents later
waves but does not discard successful sibling telemetry. Wall-clock limits share one deadline;
cumulative token and cost limits are reconciled after a wave and may therefore overshoot by the
usage of all calls already in flight.

Approval steps are exclusive waves in the dependency-ready plan. Declaration order remains the
tie-breaker: ready work before a gate can complete, the gate then pauses the run, and ready work
after it cannot start early. When execution resumes, the engine rebuilds references and cumulative
token/cost accounting from completed `StepRun` records. The `(run_id, step_key)` uniqueness
constraint also prevents a resume path from duplicating a completed step. Human waiting time is
outside the active execution deadline; `max_runtime_seconds` starts a fresh active segment on each
resume.

### Evaluation runner

`agent-evaluate` loads version-controlled JSONL cases and submits each case to the existing
synchronous run endpoint. It compares the final output with `expected_output` using exact JSON
equality and emits a machine-readable summary with a CI-compatible exit status. Evaluation does not
have a privileged execution path: each case creates the same durable run history, telemetry,
budgets, and provider calls as any other API request. Cases execute sequentially to keep ordering and
resource use predictable.

Datasets can explicitly expect a failed run for negative cases. The evaluator matches the
persisted run status and exact JSON output. Negative cases can additionally assert a literal
substring of the persisted run error, with a generic report message on mismatch. This relies
on the selected error wording; transport and API failures are never scored as cases. Existing
cases still expect a completed run unless specified.

With `--check-inputs`, the CLI validates the dataset format locally and requests the saved
workflow's required-input manifest once. It compares top-level keys locally in dataset order
instead of calling the run endpoint. The report contains case IDs and missing key names, not
inputs or outputs; regular evaluation and its report are unchanged.

Both modes support exact case selection after full local dataset validation and before any
HTTP request. Selection preserves file order and runs or checks each selected case once.

Normal evaluation can stop after the first scored case failure with `--fail-fast`. It reports
the partial results and the number of selected cases that were not started. This does not
roll back attempted runs or change how transport and API errors are handled.

The optional redacted evaluation report applies an allowlist at serialization time, after
scoring. It retains IDs, aggregate counts, and per-case pass/fail results, but never includes
expected or actual outputs or run error messages. Run creation and scoring are unchanged.

### Providers and tools

The provider boundary returns a normalized `LLMResult`, preventing provider response shapes from leaking into the engine. The tool boundary is intentionally narrow: an async callable from JSON-compatible input to output. Registries use explicit allowlists, so workflow definitions cannot import arbitrary Python code.

`GET /v1/providers` exposes the registry's sorted provider names so clients can build valid workflow
definitions against the current runtime configuration. The response deliberately omits models,
adapter objects, endpoints, and credentials. It is discovery rather than a health probe: a listed
provider is configured, but the endpoint does not call its remote service.

`GET /v1/tools` provides the corresponding sorted view of the built-in tool allowlist. It returns
names only and never invokes or serializes tool callables. Discovery communicates what the runtime
can resolve; it does not grant permission to execute a tool or validate a workflow definition.

Workflow creation uses those same API-process registries as a preflight boundary. It aggregates
unknown primary providers, fallback providers, and tools into one deterministic `422` response
before persistence. This catches configuration errors early without contacting any provider or
executing a tool. Workers still validate by resolution at execution time, so deployments must keep
API and worker registry configuration aligned.

`POST /v1/workflows/validate` accepts the same contract as creation and applies both Pydantic
structural checks and registry preflight without opening a database session or writing a workflow.
Success returns the stable topological step order, bounded dependency-ready batches, and selected
output step produced by the same `WorkflowDefinition` planning methods used by the engine. Approval
steps remain exclusive batches, and `max_parallel_steps` bounds every other batch. The endpoint
also returns sorted, unique provider and tool requirements from the same registry-preflight input,
including fallback providers and the implicit `fake` default. It exposes names only, not adapter
objects or configuration. The endpoint never contacts providers or invokes tools, so it validates
and previews a definition against the API process rather than simulating its execution.

`POST /v1/workflows/{workflow_id}/validate` runs the same planning and registry preflight for an
immutable definition already stored in the catalog. It works for active and archived workflows and
performs no state transition, so operators can detect provider or tool registry drift before a
restore without creating lifecycle events. Its response and limitations match draft validation.

Both validation routes also derive `required_input_keys` from step input values using the same
reference pattern as the runtime resolver. They report the sorted, unique keys in the `input`
namespace; object property names and references to prior-step outputs or runtime context do not
contribute. When clients submit a proposed inputs object, validation compares its keys to the
same manifest and returns the missing names. Omitted inputs skip the comparison (for saved
workflows, a request without a body skips it; an empty request object uses the run schema's empty
inputs default). The scan does not resolve values or add enforcement at run creation.

The same scan reports each step-output reference whose producer is missing or not in an earlier
execution batch. Inputs in a parallel batch are resolved before its outputs become available, so
peer references are reported even when the declaration order places the producer first. The
warnings are deduplicated per consumer and ordered by batch, consumer position within that batch,
then referenced key. Planning and execution are unchanged.

The reference scan also reports unsupported keys in the `runtime` namespace. Validation and
the execution context use the same key definitions, so reference diagnostics do not depend on
concrete run or step values. Warnings are deduplicated per consumer and sorted by batch,
consumer position, then runtime key. The parser still ignores object keys and text outside the
recognized reference grammar.

LLM steps may declare an ordered fallback chain. The engine tries the primary provider followed by
each fallback within the existing step timeout and retry boundary. Only the successful provider is
persisted on `StepRun`; failed provider attempts emit structured logs without provider exception
messages, reducing the chance of logging sensitive response data. Built-in adapters normalize
transport failures and retryable HTTP statuses (`408`, `409`, `425`, `429`, and `5xx`) as transient;
other HTTP failures and malformed successful responses are permanent. The engine always tries the
full fallback chain, then repeats it only when at least one failure was transient. Unknown failures
from custom providers remain retryable for backward compatibility. Transient provider errors can
carry a parsed `Retry-After` hint. Before repeating the chain, the engine takes the largest hint,
never shortens configured exponential backoff, and limits provider-directed waiting with
`PROVIDER_RETRY_AFTER_MAX_SECONDS`. The workflow execution deadline remains the final bound.

An LLM step can opt into `provider_timeout_seconds` to place the same independent wall-clock limit
on every call in its provider chain. Exceeding that limit cancels the local coroutine and becomes a
sanitized, transient `ProviderTimeoutError`, allowing fallback and step retry policies to proceed.
The per-step attempt timeout still wraps the complete chain, and the workflow deadline still wraps
the complete execution, so independent call limits never extend either outer budget.
Provider-specific values can be declared with `provider_timeout_overrides`. Override keys must name
providers already present in that step's chain, and a matching override takes precedence over the
shared `provider_timeout_seconds` value. Providers without an override inherit the shared value;
when neither is configured, they remain governed only by the outer step and workflow limits.

The retry loop also retains permanent provider failures for the lifetime of one active step
execution. If a mixed chain must retry because at least one failure was transient, providers that
already returned a permanent failure are skipped on later attempts. This state is step-local and
in-memory; independent steps, new runs, and recovered processes begin with the full configured
chain.

When `OPENAI_API_KEY` is configured, the provider registry also exposes `openai`. Its adapter calls
the Responses API with storage disabled, passes run and step IDs as metadata, and normalizes text and
token usage into the same `LLMResult` used by the fake provider. Credentials remain process-level
configuration and are not part of persisted workflow definitions.

OpenAI and Anthropic cost estimates use operator-supplied input and output rates per million tokens.
The rates are paired process configuration rather than persisted workflow data or a hardcoded price
catalog. This keeps model selection and pricing policy with the deployer while preserving a common
`estimated_cost_usd` field for engine enforcement and telemetry.

The `anthropic` adapter is registered under the same rule when `ANTHROPIC_API_KEY` is present. It
calls the Messages API with a bounded output-token budget and normalizes text blocks and token usage.
Non-text blocks such as model thinking remain outside the runtime's provider-neutral result shape.

## Reference model

Steps can refer to `${input.key}`, `${steps.step-key.output}`, `${runtime.run_id}`,
`${runtime.step_key}`, or `${runtime.operation_key}`. Runtime values are derived by the engine for
the current step; the operation key is `run_id:step_key`. References are resolved recursively inside
dictionaries and lists before the first attempt, so every retry and safe resume uses the same
resolved operation key. Full-value references preserve their JSON type; interpolation into a larger
string produces text.

This intentionally avoids an embedded expression language in v0.1. Expression engines add attack surface, nondeterminism, and a second programming model.

## Failure semantics

- Provider and tool calls have bounded timeouts.
- Invalid or ambiguous dependency graphs are rejected before a workflow is persisted.
- A workflow may define a cumulative wall-clock budget across calls and retry backoffs.
- A workflow may bound cumulative tokens reported by successful LLM calls.
- A workflow may bound cumulative estimated cost reported by successful LLM calls.
- A retry policy controls maximum attempts and exponential backoff.
- A failed step fails the run and prevents later steps from executing.
- A rejected approval fails the run and prevents later steps from executing.
- An approval decision is accepted only while exactly one approval step is waiting.
- Completed prior steps are retained for diagnosis.
- Error strings are recorded; production adapters must redact secrets before raising.

The workflow budget and step timeout are independent: the smaller remaining duration controls each
attempt. Exhausting the workflow budget cancels the active call, marks that step and the run failed
with `WorkflowTimeBudgetExceededError`, and prevents later steps from starting. The engine checks the
deadline at safe boundaries; it allows an active database transaction to finish, and that elapsed
time reduces the budget available to the next call.

The token budget sums prompt and completion usage after each successful LLM response. Reaching the
limit prevents another LLM call but does not block tool-only work. A response can exceed the
remaining budget because usage is not known in advance; in that case the completed step and its
usage are retained, the run fails with `WorkflowTokenBudgetExceededError`, and later steps do not
start. Provider failures that do not return normalized usage cannot be charged.

The cost budget mirrors those boundaries using each successful step's normalized
`estimated_cost_usd`. Reaching the exact limit permits tool steps but prevents another LLM call; a
single response may overshoot and remains recorded before the run fails with
`WorkflowCostBudgetExceededError`. If a cost-budgeted workflow receives a successful response with
no cost estimate, it fails closed with `WorkflowCostUnavailableError`. This prevents silently
bypassing the guardrail when a custom, fallback, or unpriced provider is selected.

## Data model

```mermaid
erDiagram
    WORKFLOW ||--o{ WORKFLOW_RUN : has
    WORKFLOW_RUN ||--o{ STEP_RUN : records
    WORKFLOW_RUN ||--o{ WORKFLOW_RUN_RECOVERY_EVENT : recovers
    WORKFLOW {
        uuid id PK
        json definition
    }
    WORKFLOW_RUN {
        uuid id PK
        string idempotency_key UK
        string status
        json inputs
        json output
    }
    STEP_RUN {
        uuid id PK
        string step_key UK
        string status
        int attempts
        float latency_ms
        int prompt_tokens
        float estimated_cost_usd
    }
    WORKFLOW_RUN_RECOVERY_EVENT {
        uuid id PK
        string outcome
        string expired_lease_owner
        datetime lease_expired_at
        datetime created_at
    }
```

## Execution modes

Execution remains synchronous by default, preserving the simple local demo. Clients can send
`Prefer: respond-async` to persist a pending run and receive `202 Accepted`; an `agent-worker`
process claims the oldest pending run with `FOR UPDATE SKIP LOCKED` and invokes the same engine.
The database is the initial queue so run creation and claim state share one transaction boundary.
Each claim stores a worker ID, heartbeat timestamp, and lease deadline. A separate database session
renews the lease during execution so provider calls do not block heartbeats.

Before claiming new work, a worker locks expired runs in bounded batches and marks each run plus
its incomplete steps as failed by default. If every interrupted provider or tool step explicitly
declares `replay_safe`, the worker instead returns the run and incomplete step records to `pending`.
The next worker preserves completed checkpoints, reuses those step records, and increments their
attempt counts before calling the targets again. An expired lease with no started step is also safe
to requeue because no external call crossed the execution boundary.

Every recovery decision appends an immutable event in the same transaction that requeues or fails
the run. The event records the outcome, previous lease owner, expired deadline, and recovery time.
Chronological lookup by run uses `(run_id, created_at, id)`, so the current run state can change
without erasing earlier worker-failure evidence. Optional keyset pagination fetches one extra row
and returns the last emitted event ID in `X-Next-Cursor`; omitting a limit preserves the original
complete list response. An optional outcome predicate uses
`(run_id, outcome, created_at, id)` while preserving the unfiltered chronological access path.
An exact, case-sensitive expired-owner predicate uses
`(run_id, expired_lease_owner, created_at, id)` to isolate repeated failures from one worker
without downloading unrelated decisions. Null owners do not match a named worker.
Timezone-aware creation bounds form a half-open interval and are applied before cursor traversal.
Separate timezone-aware lease-expiry bounds select the recorded lease deadline rather than the
later recovery time. `(run_id, lease_expired_at, created_at, id)` bounds those incident-window
queries while results and cursors remain ordered by recovery creation time. Callers may opt into
reverse chronological traversal; cursor predicates and the event-ID tie-breaker reverse with the
requested order while ascending order remains the compatibility default.
Recovery summaries reuse the exact expired-owner, recovery-time, and lease-expiry predicates, then
execute one grouped count by outcome without loading event rows. Both outcome keys remain present
when a filtered window is empty.
Workflow-level recovery history joins immutable events to their parent runs and orders the result
by recovery creation time plus event ID across every run belonging to one workflow. Each event
retains its run ID so operators can move from workflow diagnosis to run inspection. Optional
keyset pagination fetches one extra event and accepts only cursors owned by the same workflow;
omitting a limit preserves the complete-list response. An optional outcome predicate selects one
recovery decision type before cursor traversal while retaining chronological ordering. An exact,
case-sensitive expired-owner predicate isolates one worker across runs and composes with outcome
selection and pagination. Null owners do not match a named worker; the existing
`(run_id, expired_lease_owner, created_at, id)` index supports the joined query without a schema
change. Timezone-aware recovery-time bounds form a half-open interval and are applied before cursor
traversal. SQLite normalizes comparisons with `julianday`; PostgreSQL retains native datetime
predicates. Separate timezone-aware lease-expiry bounds select the recorded lease deadline while
results and cursors remain ordered by recovery creation time. The existing
`(run_id, lease_expired_at, created_at, id)` index supports these joined queries. Callers may opt
into reverse chronological traversal; cursor predicates and the event-ID tie-breaker reverse with
the requested order while ascending order remains the compatibility default.
Workflow-level recovery summaries join immutable events to their parent runs and group outcomes
across every run of one workflow. Optional recovery-time bounds use the same timezone-aware,
half-open contract, an exact expired-owner predicate isolates one worker across runs, and separate
lease-expiry bounds select the recorded deadline across runs. Existing
workflow-run and event-run indexes support the join; the response keeps explicit outcome zeroes
without materializing runs or events.

Clearing ownership fences out the previous worker. Before persisting a step result, every leased
worker locks the run row and verifies that its ownership and deadline are still valid, preventing a
late result from overwriting recovery. Replay safety is a workflow-author assertion rather than a
property the runtime can inspect. Side-effecting steps should combine it with the stable
`${runtime.operation_key}` and downstream idempotency enforcement.
