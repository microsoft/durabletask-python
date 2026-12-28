# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

FIXED

- `call_http` now sends request content as `text/plain` when no `Content-Type`
header is supplied, matching v1, instead of `application/x-www-form-urlencoded`.

## v2.0.0rc7

CHANGED

- Updated the minimum `durabletask` dependency to v1.14.1.
- Class-based entities no longer run methods whose names start with an
underscore, methods defined by `DurableEntity` such as `get_state` and
`set_state`, or attributes that are not methods of the class, as entity
operations. `delete` remains available. Orchestrators that call such a name now
get `TaskFailedError`; signal senders are not notified of the failure. The
core SDK's `@entity_operation` decorator explicitly exposes a method. The
`execute_entity()` testing helper applies the same rules and raises
`AttributeError`. If callers or queued messages use these names, follow the upgrade steps in
[entity operations](../docs/features.md#entity-operations) before upgrading
workers.

FIXED

- Synchronous Functions clients isolate channel
recovery failure tracking and triggers per SDK-owned channel and measure the
replacement cooldown from after replacement installation completes, starting at
the first channel replacement.

## v2.0.0rc6

ADDED

- Functions-bound synchronous and
asynchronous clients accept public `OrchestrationIdReusePolicy` values through
`schedule_new_orchestration()`, preserving backend defaults when omitted.
See [ID reuse](../docs/features.md#orchestration-id-reuse).
- A best-effort background check warns when a Function App's requirements allow
a future major version, which may introduce replay-breaking changes.
- Added `async def` orchestrators in preview, with the core two-argument shape,
`async def orchestrator(ctx: task.AsyncOrchestrationContext, input)`, and
`df.call_http()` for durable HTTP requests from durabletask orchestration
contexts. The async orchestrator API and replay behavior may change before
general availability. See the [async contract](../docs/async-orchestrators.md)
for supported operations, dispatch cleanup, and replay/upgrade precautions.
- Added opt-in `HttpRetryOptions` on `context.call_http()` for durable initial
request retries with configurable timing and status selection. Empty or omitted
status lists select all non-2xx responses; exhausted retries fail the call.
Subsequent 202 Location polls do not inherit the policy. See
[usage and upgrade guidance](README.md#durable-http-failure-retries).

CHANGED

- Updated the minimum `durabletask` dependency to v1.14.0.
- Generator orchestrators that first yield a non-task now fail on their first
dispatch with `TypeError` rather than remaining pending or failing later.

FIXED

- Exponential backoff that exceeds `max_retry_interval` no longer fails the
orchestration with `OverflowError`. See the [core upgrade guidance](../CHANGELOG.md#v1140)
for rollback precautions.
- Async Functions clients now recover their
gRPC channel after consecutive transport failures without retrying the failed
call or interrupting other active RPCs on that client.
- Activity and sub-orchestration
`retry_timeout` decisions use replay-safe orchestration time rather than
wall-clock time. See the [core upgrade guidance](../CHANGELOG.md#v1140)
for histories that recorded timeout failures under the previous behavior.
- Async and synchronous Functions-bound clients now propagate the calling
function's invocation ID in gRPC metadata, enabling host client-operation log
correlation even when synchronous clients are cached across invocations.
- Functions clients now remove HTTP URL paths from the host RPC address before
they connect through gRPC. Both async and sync clients keep the host and port.
- Functions orchestration queries now request at most 1000 instances per page
to support Azure Table Storage. Smaller explicit page sizes are kept. Queries
still return all matching instances, including results after an empty page
with a continuation token.

## v2.0.0rc5

ADDED

- Added inherited Blob payload access scopes, including JSON-quoted references,
with a configured-container default and explicit account-wide and
additional-account opt-ins; see
[access scopes](../docs/features.md#blob-payload-access-scopes).
- Added inherited `blob:v2` payload reference support through `BlobPayloadStore`,
preserving Functions-compatible JSON-quoted references and v1 reads within the
configured payload access scopes. Older Python SDK versions cannot read v2; see the
[core upgrade guidance](../docs/features.md#cross-sdk-compatibility).

CHANGED

- Updated the minimum `durabletask` dependency to v1.13.1.

FIXED

- Compressed Blob payload uploads now set the GZIP encoding property through
the core store, and marked downloads decode explicitly. Upgrade all Python
readers before enabling new writers; existing headerless blobs still require
their original compression setting. See the
[core compatibility guidance](../docs/features.md#cross-sdk-compatibility).

## v2.0.0rc4

ADDED

- Added inherited `OrchestrationQuery.task_hub_names` support to filter
orchestration instances by one or more task hubs.
- Added `DFApp.configure_serialization(ensure_ascii=False)` to opt in to compact
Unicode JSON for durable payloads. The default remains ASCII-escaped JSON.

CHANGED

- Updated the minimum `durabletask` dependency to v1.13.0.
- Updated the minimum `azure-functions` dependency to v2.4.0b1.
- Client and worker context managers now preserve Functions subclass types in
type checkers. Python 3.13 remains the minimum supported version.
- Multiple task completion callback failures now raise the built-in
`ExceptionGroup`; a single failure is still raised directly. Branches on the
previous aggregate type or message can change during replay; see the
[core upgrade warning](../CHANGELOG.md#v1130).

FIXED

- `EntityInstanceId` and the compatibility `EntityId` are now immutable and
hashable, with a diagnostic `repr`.
- Activity and sub-orchestration retry policies, including compatibility
`RetryOptions`, now honor `failureDetails.isNonRetriable`. Histories that already
retried such failures can replay differently; drain affected instances on the
previous SDK before upgrading.
- Grouped failures now retain nested exception messages, tracebacks, and notes.
- Oversized payloads now fail validation before any uploads or replacements.
- Unexpected orchestration execution, result serialization, and teardown
failures now produce a failed response instead of losing the response.
- Orchestrator generators are now closed at each dispatch boundary, so
`finally` blocks and context-manager exits may run repeatedly before completion.
See [cleanup semantics](../docs/supported-patterns.md#cleanup-in-orchestrator-finally-blocks).
- Async cancellation during generator teardown no longer replaces dispatch
responses or version-rejection abandonment.

## v2.0.0rc3

ADDED

- Added Python 3.15 support. The minimum supported Python version remains 3.13.

CHANGED

- Updated the minimum `durabletask` dependency to v1.12.0.

FIXED

- With the corresponding core `durabletask` SDK fix, shared or duplicate pending
tasks no longer strand native `when_all` or compatibility `context.task_all()`
groups. This correction can change shared nested `when_any` / `context.task_any()`
race winners during replay; see the [core changelog](../CHANGELOG.md) for upgrade
guidance. This release requires `durabletask` v1.12.0 or later and adopts this
correction.
- With the corresponding core `durabletask` SDK fix, single-instance
`purge_orchestration()` requests from `DurableFunctionsClient` and
`SyncDurableFunctionsClient` now explicitly target orchestrations rather than
entities. This also applies to the `purge_instance_history()` compatibility alias.
- With the corresponding core `durabletask` SDK fix, timer callbacks no longer
schedule additional long-timer chunks, retry activities or sub-orchestrations,
or resume orchestrator code after completion, failure, termination, or
continue-as-new. This applies to both native and compatibility orchestration APIs.
- With the corresponding core `durabletask` SDK fix,
`continue_as_new(..., save_events=True)` preserves the global arrival order
of unconsumed buffered external events across different event names.
- With a corrected core `durabletask` SDK, native durabletask orchestrators
preserve external events arriving after `continue_as_new(..., save_events=True)`
instead of losing them to abandoned waits.

## v2.0.0rc2

ADDED

- Added `DFApp.configure_large_payloads(payload_store=...)` to externalize large
durable payloads to Azure Blob Storage or a custom payload store.
- Configured clients automatically hydrate stored payloads, including
orchestration history and entity operation inputs and results.

CHANGED

- Updated the minimum `durabletask` dependency to v1.11.0.

FIXED

- Preserved the application's source directory in `context.function_directory`
for decorated activities and durable-client functions.
- With a corrected core `durabletask` SDK, nested `when_all` and `when_any`
composites now complete correctly instead of leaving their enclosing composite
waiting. This also applies to the compatibility APIs `context.task_all()` and
`context.task_any()`.

> [!WARNING]
> **Replay-breaking bug fix:** Existing instances that progressed past a nested
> race under the previous behavior can select a different winner during replay
> and fail with `NonDeterminismError`. Ordinary, non-nested composites are
> unaffected. This warning also applies when upgrading from earlier
> `azure-functions-durable` 2.x prereleases, including release candidates. See
> the [core changelog](../CHANGELOG.md) for the affected scenario and guidance on
> draining or isolating existing instances before upgrading.
>
> Pinning `azure-functions-durable` v2 alone does not pin the core SDK. Its
> open-ended `durabletask[opentelemetry]` dependency allows a fresh dependency
> resolution to select a newer core SDK containing this fix even when the
> provider version is unchanged. Pin or lock `durabletask` as well to control
> when this behavior change is adopted.

## v2.0.0rc1

CHANGED

- Updated the minimum `durabletask` dependency to v1.10.1.

## v2.0.0b3

ADDED

- Added an optional timeout to filtered orchestration purges through
`DurableFunctionsClient` and `SyncDurableFunctionsClient`.
- Added inherited `OrchestrationQuery.instance_id_prefix` support to retrieve
orchestration instances whose IDs begin with a specified prefix.

CHANGED

- Updated the minimum `durabletask` dependency to v1.10.0.
- Durable Functions client and worker logs now use the Azure Functions
host-managed `azure.durable_functions` logger hierarchy instead of private SDK
handlers. Configure their level, destination, and telemetry routing through the
standard Functions/Python logging configuration.
- Updated the v2 migration guidance and samples to use the public Azure
Functions extension bundle, which now includes an AFD v2-compatible extension.

FIXED

- Fixed deprecated `DurableFunctionsClient.suspend()` and `resume()` methods
discarding their `reason` arguments. Reasons are now forwarded to the Durable
Task backend.

## v2.0.0b2

ADDED

- Durabletask-native orchestrations can now use
`OrchestrationContext.send_event()` for replay-safe, one-way event delivery to
another orchestration instance.
- Added PEP 561 type information so strict type checkers recognize
`azure.durable_functions` as a typed package.
- Added `azure.durable_functions.testing.execute_entity()` for unit testing
function-style and class-based entities without a Functions host or Durable Task
backend. The helper returns the operation result, resulting state, and typed
signal/orchestration actions.
- Distributed tracing now correlates OpenTelemetry spans created by orchestrator
user code with the Durable Functions host trace while avoiding duplicate
orchestration, activity, entity, client-start, and client-event lifecycle spans
from the Python SDK.
- Added `SyncDurableFunctionsClient`. `DFApp.durable_client_input()` now injects
the synchronous client into synchronous functions and the asynchronous client
into coroutine functions. Both clients support scheduled-task and history-export
APIs without an async-to-sync bridge.
- Added runnable 2.x samples for function chaining, fan-out/fan-in, human
interaction, and durable entities, plus a migration guide for applications
upgrading from 1.x.

CHANGED

- Updated the minimum `durabletask` dependency to v1.9.0. Its reduced replay
allocations, cached handler metadata, one-pass history serialization, and
bounded async work-item task creation improve orchestration and entity
throughput and memory efficiency for Durable Functions applications.
- `FailureDetails.error_type` now uses fully-qualified type names, and
`FailureDetails.is_caused_by()` provides base-type-aware matching. See the core
`durabletask` changelog for compatibility details.
- Reused host-driven orchestration and entity workers across invocations,
avoiding repeated allocation of unused worker resources.

FIXED

- The v1-compatible `get_status()` API now supports `show_history` and
`show_history_output`, including compacted `historyEvents` output without an
additional history request when history is not requested. Failed activity and
sub-orchestration events expose the structured `FailureDetails` supplied by
the gRPC host, but not the v1-only top-level `Reason` and `Details` fields,
which are not represented by the shared gRPC history protocol.
- Check-status responses now include the standard `Retry-After: 10` polling
header. Failed orchestrations return HTTP 200 from the wait helper by default;
callers can request HTTP 500 responses through
`return_internal_server_error_on_failure`.
- HTTP management payloads now preserve the host-provided management URL
templates and configured HTTP base paths, include `rewindPostUri`, encode
instance IDs, and use forwarded request origins when enabled by the host.
- Fixed deprecated v1 status-query methods omitting orchestration output,
custom status, and failure details when input display was disabled.
- Fixed asynchronous durable-client construction failing after an application
event loop had been closed or cleared.
- Prevented Durable HTTP calls from forwarding managed identity tokens,
authorization headers, cookies, proxy credentials, or function keys to
cross-origin redirect and polling targets. Function keys are now removed from
every `202 Accepted` poll, including same-origin polls, because the initial
function-level key may not authorize the status endpoint. Direct client
invocation of the internal HTTP polling orchestrator is now rejected.

## 2.0.0b1

First preview (beta) release of `azure-functions-durable` 2.x — a ground-up
rewrite of the Azure Durable Functions Python SDK built on top of the
[`durabletask`](https://pypi.org/project/durabletask/) SDK. This is a preview
release; APIs may change before the stable 2.0.0.

### Why the rewrite

The 1.x SDK implemented the Durable Functions out-of-process programming model
directly, with its own orchestration action/state model and a JSON protocol
tailored to the classic Durable Functions host extension. 2.x instead builds on
the `durabletask` Python SDK — the same gRPC-based runtime that powers the
Durable Task Scheduler (DTS) and the modern Durable Functions host. Building on
durabletask means:

- a single orchestration/entity execution core, serialization pipeline, and
  retry/versioning implementation shared with the broader durabletask
  ecosystem, instead of a Functions-specific reimplementation;
- Functions users can adopt durabletask-native APIs and patterns directly,
  while existing v1 code keeps working through the compatibility layer; and
- less protocol drift between the Python worker and the durable backend.

### Underlying packages

- [`durabletask`](https://pypi.org/project/durabletask/) — orchestration and
  entity client/worker, executed over gRPC.
- [`azure-functions`](https://pypi.org/project/azure-functions/) — the
  decorator/binding programming model (`DFApp` / `Blueprint`).
- [`azure-identity`](https://pypi.org/project/azure-identity/) — Managed
  Identity token acquisition for durable HTTP calls.

### Breaking changes (from `azure-functions-durable` 1.x)

- **Python 3.13+ is now required** (1.x supported 3.10+). On Functions Python
  workers older than 3.13, worker dependencies are not isolated from your app's
  dependencies, which causes a `grpc` version conflict with the durable runtime
  at load time. Python 3.13 enables worker dependency isolation, avoiding the
  collision.
- **The classic (v1) programming model has been dropped.** Only the
  decorator-based application model (`DFApp` / `Blueprint`, the Python v2
  programming model) is supported; the `function.json`-based model is not.
- **The OpenAI Agents integration has been removed.** The
  `azure.durable_functions.openai_agents` package (durable OpenAI Agents SDK
  orchestration) is not part of 2.x.
- **Runtime target.** 2.x speaks the durabletask gRPC protocol used by the
  Durable Task Scheduler and the modern Durable Functions host, rather than the
  classic Durable Functions extension protocol.
- **Primary client and context APIs use durabletask names.** The main surface
  is now durabletask's (e.g. `schedule_new_orchestration`,
  `get_orchestration_state`, `wait_for_orchestration_completion`). The v1
  `DurableOrchestrationClient` method names remain available as deprecated
  aliases that emit `DeprecationWarning` (see [Deprecated](#deprecated)).

### Added

New capabilities beyond the v1 surface, most inherited from `durabletask`:

- **durabletask-native authoring.** Two-argument orchestrator, entity, and
  activity functions (`def orchestrator(ctx, input)`, `def entity(ctx, input)`,
  `def activity(ctx, input)`) and class-based entities (`DurableEntity`) are
first-class, alongside the supported v1-style single-argument functions. For
activities, `activity_trigger` adapts a two-argument `(ctx, input)` function
to the host's single-input calling convention automatically (the context is a
placeholder object; accessing context attributes raises `NotImplementedError`).
- **`DurableFunctionsClient.rewind_orchestration(...)`** rewinds a failed
  orchestration to its last known good state (inherited from durabletask).
- **`DFApp.configure_scheduled_tasks()`** opts an app in to durabletask
  scheduled (recurring) tasks by registering the schedule entity and operation
  orchestrator. Schedules are then managed from a client via
  `durabletask.scheduled.ScheduledTaskClient`. Scheduled tasks are not
  registered unless this method is called.
- **`DFApp.configure_history_export(writer=...)`** opts an app in to durabletask
  history export by registering the export-job entity, driving orchestrator, and
  activities. Supply the `HistoryWriter` here; the activities resolve their
  durabletask client per invocation from a `durable_client_input` binding, so
  the export activities run correctly across a scaled-out, multi-worker
  deployment (each invocation resolves its own client). This is a correctness
  property, not a large-export throughput guarantee. Export jobs are
  driven from a client via
  `durabletask.extensions.history_export.ExportHistoryClient`. Continuous export
  (`ExportMode.CONTINUOUS`) is not supported on Azure Functions: the
  Functions-registered export entity rejects it at job creation (the job ends
  `FAILED` with an explanatory reason). Continuous tailing needs the host's
  `ListInstanceIds` gRPC call, which the Durable Functions host extension does
  not implement; the instance-enumeration activity uses a Functions-specific
  implementation based on `QueryInstances` for the same reason. This is an
  experimental beta feature intended for bounded, low-volume batch-export
  windows: the `QueryInstances`-based enumeration re-scans and re-sorts the
  terminal-instance population for each batch, so it is not yet suited to
  production-scale history export. Efficient large exports depend on a
  host-side completed-time paging API that the host extension does not yet
  provide.
- **`DurableOrchestrationContext.call_http(...)`** makes durable HTTP calls from
  orchestrators, restoring the v1 API. The request is executed by a built-in
  activity and, when the endpoint responds with `202 Accepted` and a `Location`
  header, is automatically polled to completion (honoring `Retry-After`).
  `ManagedIdentityTokenSource` can be supplied to attach a Managed Identity
  bearer token to the request. `DurableHttpRequest` and `DurableHttpResponse`
  are exported from `azure.durable_functions`.
- **`orchestration_trigger(..., input_type=...)`** decodes a v1-style
  `context.get_input()` to the declared type; a call-site `expected_type` on
  `get_input` takes precedence.

### Compatibility with v1

To ease migration, 2.x ships a compatibility layer over the durabletask
surface:

- **v1-style single-argument functions** (`def orchestrator(context)`,
  `def entity(context)`) are supported. The worker detects the function shape
  and, for single-argument functions, delivers a functional
  `DurableOrchestrationContext` / `DurableEntityContext` that wraps the
  durabletask context and exposes the v1 API — for orchestrations:
  `get_input`, `call_activity`/`call_activity_with_retry`,
  `call_sub_orchestrator`/`call_sub_orchestrator_with_retry`, `create_timer`,
  `wait_for_external_event`, `continue_as_new`, `set_custom_status`,
  `task_all`/`task_any`, `call_entity`/`signal_entity`, `new_uuid`/`new_guid`,
  `custom_status`, `will_continue_as_new`, `parent_instance_id`, and
  `function_context`; and for entities: `entity_name`, `entity_key`,
  `operation_name`, `get_input`, `get_state` (with `initializer`), `set_state`,
  `set_result`, and `destruct_on_exit`. The operation result is taken from
  `set_result(...)`, falling back to the function's return value.
- **v1 return-type wrappers** `DurableOrchestrationStatus`,
  `PurgeHistoryResult`, and `EntityStateResponse` are returned by the deprecated
  client methods and exported from `azure.durable_functions`.
- **`HttpManagementPayload`** subclasses `dict`, so it is directly
  JSON-serializable via `json.dumps(payload)` and supports mapping-style access,
  matching v1 usage.
- **`create_http_management_payload`** accepts either the durabletask
  `(request, instance_id)` or the v1 `(instance_id)` signature.

### Deprecated

These v1 names are retained as shims that delegate to their durabletask
equivalents and emit `DeprecationWarning`; prefer the durabletask names in new
code:

- `DurableOrchestrationClient` (alias for `DurableFunctionsClient`) and its
  method names: `start_new`, `get_status`, `get_status_all`, `get_status_by`,
  `raise_event`, `terminate`, `purge_instance_history`,
  `purge_instance_history_by`, `suspend`, `resume`, `restart`,
  `read_entity_state`, `get_client_response_links`, and
  `wait_for_completion_or_create_check_status_response`.
- `rewind(...)` — delegates to `rewind_orchestration(...)`.
- `signal_entity(..., operation_input=...)` — `operation_input` is an alias for
  `input`; `task_hub_name` / `connection_name` are accepted and ignored.
- `RetryOptions` — maps the v1 millisecond-based constructor onto durabletask
  `RetryPolicy` (which uses `timedelta`). `RetryPolicy` is also exported from
  `azure.durable_functions`.
- Compatibility aliases exported from `azure.durable_functions`:
  `DurableOrchestrationContext`, `DurableEntityContext`, `EntityId`,
  `ManagedIdentityTokenSource`, `TokenSource`, `Entity`, and
  `OrchestrationRuntimeStatus`.

### Known limitations

- Orchestration history is not exposed on the context;
  `DurableOrchestrationContext.histories` raises `NotImplementedError`. Use the
  client's `get_orchestration_history(...)` instead.
