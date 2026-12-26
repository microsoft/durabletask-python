# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

FIXED

- Expected orchestration start and completion wait timeouts no longer reset the
  transport-failure streak used by SDK-owned channels for recovery.

## v1.14.1

CHANGED

- Updated the minimum `durabletask` dependency to v1.14.1, including the
`azure-blob-payloads` extra.
- Class-based entities no longer run methods whose names start with an
underscore, methods defined by `DurableEntity` such as `get_state` and
`set_state`, or attributes that are not methods of the class, as entity
operations. `delete` remains available. Orchestrators that call such a name now
get `TaskFailedError`; signal senders are not notified of the failure. The
core SDK's `@entity_operation` decorator explicitly exposes a method. If callers
or queued messages use these names, follow the upgrade steps in
[entity operations](../docs/features.md#entity-operations) before upgrading
workers.

FIXED

- `DurableTaskSchedulerClient` isolates channel
recovery failure tracking and triggers per SDK-owned channel so retired channels
cannot affect the active channel, and measures replacement cooldown from after
replacement installation completes, starting at the first channel replacement. See
[channel recovery](../docs/supported-patterns.md#grpc-client-channel-recovery).

## v1.14.0

ADDED

- Synchronous and asynchronous clients
accept public `OrchestrationIdReusePolicy` values to control duplicate instance
IDs without changing backend defaults. See [ID reuse](../docs/features.md#orchestration-id-reuse).
- `DurableTaskSchedulerWorker` accepts
`async def` orchestrators in preview, with an automatically supplied async
context, cold durable operations, and supported asyncio composition. The API
and replay behavior may change before general availability. See the
[async contract](../docs/async-orchestrators.md) for supported operations, dispatch cleanup
and replay/upgrade precautions.

CHANGED

- Updated the minimum `durabletask` dependency to v1.14.0, including the
`azure-blob-payloads` extra.
- Generator orchestrators that first yield a non-task now fail on their first
dispatch with `TypeError` rather than remaining pending or failing later.

FIXED

- Exponential backoff that exceeds `max_retry_interval` no longer fails the
orchestration with `OverflowError`. See the [core upgrade guidance](../CHANGELOG.md#v1140)
for rollback precautions.
- `AsyncDurableTaskSchedulerClient` now
recreates its SDK-owned channel after consecutive transport failures without
retrying the failed call or interrupting other active RPCs. See
[channel recovery](../docs/supported-patterns.md#grpc-client-channel-recovery).
- Scheduler clients and workers replay backend affinity cookies on SDK-created
channels. Caller cookies take precedence; see the [core changelog](../CHANGELOG.md#v1140).
- Workers automatically
reconnect when a completion or abandonment cannot be confirmed, so work is not
left assigned to an otherwise healthy stream. Older workers keep their previous
behavior during rollout. Running activities can overlap redelivery after the
drain timeout. See [worker stream recovery](../docs/supported-patterns.md#grpc-worker-stream-recovery).
- Azure Managed spans use
the `Microsoft.DurableTask` OpenTelemetry instrumentation scope. Update queries,
dashboards, and collector filters that match the previous `durabletask` scope.
- When an orchestration is scheduled without an instance ID, its OpenTelemetry
producer span now records the ID actually sent to the backend.
- Activity and sub-orchestration
`retry_timeout` decisions use replay-safe orchestration time rather than
wall-clock time. See the [core upgrade guidance](../CHANGELOG.md#v1140)
for histories that recorded timeout failures under the previous behavior.
- Type discovery now recognizes
`dict`, `Mapping`, and `tuple` container annotations wrapping reconstructable types,
automatically reconstructing recorded inputs and inferred activity results into typed model
instances. See the [core upgrade warning](../CHANGELOG.md#v1140) for replay-breaking
guidance and dependency pinning recommendations.

## v1.13.1

ADDED

- Added inherited Blob payload access scopes with a configured-container default
and explicit account-wide and additional-account opt-ins; see
[access scopes](../docs/features.md#blob-payload-access-scopes).
- Added inherited `blob:v2` payload reference support through `BlobPayloadStore`,
including v2 uploads and v1-compatible reads within the configured payload
access scopes. Older Python SDK versions cannot read v2; see the
[core upgrade guidance](../docs/features.md#cross-sdk-compatibility).

CHANGED

- Updated the minimum `durabletask` dependency to v1.13.1, including the
`azure-blob-payloads` extra.

FIXED

- Worker response externalization now reports invalid Blob upload paths and
payload-size violations as non-retriable orchestration, activity, and entity
operation failures, preserving entity lock release and transient Storage retries.
Failed entity batches retain their original state and discard new actions.
- Compressed Blob uploads now set the GZIP encoding property, and marked
downloads decode explicitly through the core store. Upgrade all Python readers
before enabling new writers; headerless blobs still require their original
compression setting. See the [core compatibility guidance](../docs/features.md#cross-sdk-compatibility).

## v1.13.0

ADDED

- Added inherited `OrchestrationQuery.task_hub_names` support to filter
orchestration instances by one or more task hubs.
- Added inherited deterministic set and frozenset serialization.
Generic set reconstruction is opt-in through `JsonDataConverter`; enabling it
for existing orchestrations can change replay behavior.

CHANGED

- Updated the minimum `durabletask` dependency to v1.13.0, including the
`azure-blob-payloads` extra.
- Dropped Python 3.10 support. Python 3.11 or later is now required.
- Client and worker context managers now preserve Azure Managed subclass types
in type checkers.
- Multiple task completion callback failures now raise the built-in
`ExceptionGroup`; a single failure is still raised directly. Branches on the
previous aggregate type or message can change during replay; see the
[core upgrade warning](../CHANGELOG.md#v1130).

FIXED

- `EntityInstanceId` is now immutable and hashable, with a diagnostic `repr`.
- Activity and sub-orchestration retry policies now honor
`failureDetails.isNonRetriable`. Histories that already retried such failures
can replay differently; drain affected instances on the previous SDK before
upgrading.
- Grouped failures now retain nested exception messages, tracebacks, and notes.
- Oversized payloads now fail validation before any uploads or replacements.
Orchestrations exceeding the external payload storage limit fail without
retrying and release entity locks; transient payload-store failures remain
retryable.
- Unexpected orchestration failures no longer leave accepted work unfinished.
- Orchestrator generators are now closed at each dispatch boundary, so
`finally` blocks and context-manager exits may run repeatedly before completion.
See [cleanup semantics](../docs/supported-patterns.md#cleanup-in-orchestrator-finally-blocks).
- Async cancellation during generator teardown no longer replaces dispatch
responses or version-rejection abandonment.

## v1.12.0

ADDED

- Added Python 3.15 support.

CHANGED

- Updated the minimum `durabletask` dependency to v1.12.0, including the
`azure-blob-payloads` extra.

FIXED

- With the corresponding core `durabletask` SDK fix, shared or duplicate pending
tasks no longer leave `when_all` groups waiting after their children complete.
This correction can change shared nested race winners during replay; see the
[core changelog](../CHANGELOG.md) for upgrade guidance. This release requires
`durabletask` v1.12.0 or later and adopts this correction.
- With the corresponding core `durabletask` SDK fix, single-instance
`purge_orchestration()` requests from synchronous and asynchronous Azure Managed
clients now explicitly target orchestrations rather than entities.
- With the corresponding core `durabletask` SDK fix, timer callbacks no longer
retry activities or sub-orchestrations, or resume orchestrator code after
completion, failure, termination, or continue-as-new. Azure Managed uses native
long timers without chunking; the core long-timer chunking correction does not
change that behavior.
- With the corresponding core `durabletask` SDK fix,
`continue_as_new(..., save_events=True)` preserves the global arrival order
of unconsumed buffered external events across different event names.
- With a corrected core `durabletask` SDK, external events arriving after
`continue_as_new(..., save_events=True)` are no longer lost to abandoned waits
and are carried into the next execution.

## v1.11.0

ADDED

- Added optional `resource_id` configuration for the token audience on
`DurableTaskSchedulerClient`, `AsyncDurableTaskSchedulerClient`,
`DurableTaskSchedulerWorker`, `SandboxActivitiesClient`, and `SandboxWorker`.
Explicit values override region defaults and support custom resource URIs.
Surrounding whitespace, trailing slashes, and an existing `/.default` suffix
are normalized before token requests; values that become empty are rejected.

CHANGED

- Updated the base dependency to `durabletask` v1.11.0.
- When `resource_id` is omitted or empty, Azure Managed clients and workers now
use `https://durabletask.azure.us` if `REGION_NAME` starts with `usgov` or `usdod`
(case-insensitive). Other regions, including an unset `REGION_NAME`, retain
`https://durabletask.io`. The endpoint and credential authority remain separately
configured.

FIXED

- With the corresponding core SDK update, asynchronous Azure Blob payload
transfers no longer block the event loop during compression or decompression.
- Orchestrations using a corrected core `durabletask` SDK no longer remain
blocked when a nested `when_all` or `when_any` task completes, including patterns
such as `when_any([cancel, when_all(tasks)])`.

> [!WARNING]
> **Replay-breaking bug fix:** Existing instances that progressed past a nested
> race under the previous behavior can select a different winner during replay
> and fail with `NonDeterminismError`. Ordinary, non-nested composites are
> unaffected. See the [core changelog](../CHANGELOG.md) for the affected scenario
> and guidance on draining or isolating existing instances before upgrading.
>
> Pinning `durabletask.azuremanaged` alone does not pin the core SDK. Its
> open-ended `durabletask` dependency allows a fresh dependency resolution to
> select a newer core SDK containing this fix even when the provider version is
> unchanged. Pin or lock `durabletask` as well to control when this behavior
> change is adopted.

## v1.10.1

CHANGED

- Updated the base dependency to `durabletask` v1.10.1.

## v1.10.0

ADDED

- Added a `logger` parameter to `DurableTaskSchedulerClient`,
`AsyncDurableTaskSchedulerClient`, and `DurableTaskSchedulerWorker`.
Applications can now provide fully configured loggers without the SDK modifying
them.
- Added `exception_properties_provider` to `DurableTaskSchedulerWorker` for
attaching portable custom properties to activity, entity, and orchestration
failures.
- Added an optional timeout to filtered orchestration purges through
`DurableTaskSchedulerClient` and `AsyncDurableTaskSchedulerClient`.
- Added inherited `OrchestrationQuery.instance_id_prefix` support to retrieve
orchestration instances whose IDs begin with a specified prefix.
- Added optional `reason` parameters to suspend and resume operations inherited
from `TaskHubGrpcClient` and `AsyncTaskHubGrpcClient`.

CHANGED

- Updated the base dependency to `durabletask` v1.10.0.
- Deprecated the `log_handler` and `log_formatter` parameters on
`DurableTaskSchedulerClient`, `AsyncDurableTaskSchedulerClient`, and
`DurableTaskSchedulerWorker`. Configure and pass a `logger` instead. These
parameters will be removed in a future major release.

## v1.9.0

CHANGED

- Updated the base dependency to `durabletask` v1.9.0.
- `DurableTaskSchedulerClient` and `DurableTaskSchedulerWorker` no longer block on an Azure
  credential round trip while being constructed. The access token is now acquired on the first
  request instead, so constructing a client or worker that is never used costs nothing. As a
  result, credential failures (for example an unavailable managed identity or a misconfigured
  `DefaultAzureCredential`) now surface from the first request rather than from the constructor.
  The exception type and message are unchanged; only the timing differs.
- Importing `durabletask.azuremanaged.preview.sandboxes` no longer loads the sandbox worker
  runtime or `azure-identity` up front. The package's public names are now resolved on first
  use, which roughly halves import cost for callers that only declare sandbox worker profiles
  or use the sandbox client. Exported names, `__all__`, and import paths are unchanged.
- `FailureDetails.error_type` now carries the fully-qualified type name (e.g. `durabletask.task.TaskFailedError`) instead of the bare class name, and the new `FailureDetails.is_caused_by()` helper is available (both inherited from durabletask). See the core `durabletask` changelog for details, including the breaking-change notes.
- Improved async access token refresh concurrency handling to avoid duplicate
  refresh operations under concurrent access, matching the existing sync
  behavior.
- Improved sandbox worker startup and recovery performance by indexing activity
  overlap validation, caching SDK version metadata, and reusing the registration
  transport across transient failures.

FIXED

- Fixed `AsyncDurableTaskSchedulerClient` failing during construction when no
  current event loop was set. Its async gRPC channel is now created on first
  use and bound to the event loop performing the request.

## v1.8.0

- Updates base dependency to durabletask v1.8.0.
- Added `rewind_orchestration()` to `DurableTaskSchedulerClient` and `AsyncDurableTaskSchedulerClient` (inherited from the base clients) to rewind a failed orchestration instance to its last known good state.
- Fixed Durable Task Scheduler workers stopping permanently when the service reset
  the `GetWorkItems` stream.

## v1.7.2

- Updates base dependency to durabletask v1.7.2.

## v1.7.1

- Updates base dependency to durabletask v1.7.1

## v1.7.0

- Updates base dependency to durabletask v1.7.0.

ADDED

- `DurableTaskSchedulerWorker`, `DurableTaskSchedulerClient`, and the async
  client now accept a `data_converter` argument and forward it to the base
  worker/client, so a custom `durabletask.serialization.DataConverter` (for
  example a pydantic-backed one) can be used with the Durable Task Scheduler.

## v1.6.0

- Updates base dependency to durabletask v1.6.0.
- Added preview support for Durable Task Scheduler on-demand sandbox
  activities under `durabletask.azuremanaged.preview.sandboxes`. Applications
  can declare sandbox activities (with optional per-activity versions),
  register sandbox worker profiles, and run a sandbox activity worker that
  establishes a live worker session and dispatches only the activities it
  has registered.

## v1.5.0

- Updates base dependency to durabletask v1.5.0
- Improved type coverage benefits Azure Managed users: `create_timer` now
  returns the specific `TimerTask` type and `when_any` is generic so the
  completing child task is type-checked through `DurableTaskSchedulerClient`,
  `AsyncDurableTaskSchedulerClient`, and `DurableTaskSchedulerWorker` derived
  orchestrations.
- gRPC client interceptors in the core SDK now use the public
  `grpc.ClientCallDetails` / `grpc.aio.ClientCallDetails` types instead of
  private internal namedtuples. Any custom DTS auth interceptor built on the
  same pattern as `DTSDefaultClientInterceptorImpl` should retype its
  `_intercept_call` override parameter accordingly. This is a type-level change
  only and does not alter runtime behavior.
- Added optional `interceptors`, `channel`, and `channel_options` parameters to
  `DurableTaskSchedulerClient`, `AsyncDurableTaskSchedulerClient`, and
  `DurableTaskSchedulerWorker` to allow combining custom gRPC interceptors with
  DTS defaults and to support pre-configured/customized gRPC channels.
- Added pass-through `resiliency_options` support on
  `DurableTaskSchedulerClient`, `AsyncDurableTaskSchedulerClient`, and
  `DurableTaskSchedulerWorker` so Azure Managed applications can use the core
  SDK's gRPC resiliency option types through their constructors.
- Added `workerid` gRPC metadata on Durable Task Scheduler worker calls for
  improved worker identity and observability.
- Improved sync access token refresh concurrency handling to avoid duplicate
  refresh operations under concurrent access.

## v1.4.0

- Updates base dependency to durabletask v1.4.0
  - Includes restart support, batch actions, work item filtering, timer improvements,
    distributed tracing improvements, and entity bug fixes
- Added `AsyncDurableTaskSchedulerClient` for async/await usage with `grpc.aio`
- Added `DTSAsyncDefaultClientInterceptorImpl` async gRPC interceptor for DTS authentication
- Added `payload_store` parameter to `DurableTaskSchedulerWorker`,
  `DurableTaskSchedulerClient`, and `AsyncDurableTaskSchedulerClient`
  for large payload externalization support
- Added `azure-blob-payloads` optional dependency that installs
  `durabletask[azure-blob-payloads]` — install with
  `pip install durabletask.azuremanaged[azure-blob-payloads]`
- Improved worker timer handling to align with durabletask timer updates

## v1.3.0

- Updates base dependency to durabletask v1.3.0
  - See durabletask changelog for more details

## v1.2.0

- Updates base dependency to durabletask v1.2.0
  - See durabletask changelog for more details

## v1.1.0

CHANGED:

- Updates base dependency to durabletask v1.1.0
  - See durabletask changelog for more details

## v1.0.0

CHANGED:

- Supported Python versions are now 3.10- 3.14. Python 3.9 is end of life and has been removed.
- Updates base dependency to durabletask v1.0.0
  - See durabletask changelog for more details
- Allow logging configuration for DurableTaskSchedulerClient

## v0.4.0

- Updates base dependency to durabletask v0.5.0
  - Adds support for Durable Entities

## v0.3.1

- Updates base dependency to durabletask v0.4.1
  - Fixed an issue where orchestrations would still throw non-determinism errors,
    even when versioning logic should have prevented it

## v0.3.0

- Updates base dependency to durabletask v0.4.0
  - Added support for orchestration and activity tags
  - Added support for orchestration versioning and versioning logic in the worker
