# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project
adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

ADDED

- Added public `OrchestrationIdReusePolicy` with typed deduplication statuses for
synchronous and asynchronous orchestration scheduling, including legacy
`OrchestrationStatus.CANCELED`. Omission preserves backend defaults; existing
protobuf policies remain supported. See [ID reuse](docs/features.md#orchestration-id-reuse).
- Added `async def` orchestrators in preview; their API and replay behavior may
change before general availability. They receive an `AsyncOrchestrationContext`
whose durable operations are cold coroutines, support durable asyncio timers
and ordered composition such as `asyncio.gather`, `asyncio.TaskGroup`, and
`asyncio.timeout`, and offer event waits with owned cancellation and timeouts.
`as_task_context()` and `Task.wait()` interoperate with eager durable task
handles. Pass `return_type` to type and reconstruct async sub-orchestration
results. `asyncio.wait` and `asyncio.as_completed` are not supported.

> [!WARNING]
> Async cleanup can run at every dispatch, including suspension; it is not
> durable workflow compensation. Converting running orchestrations can alter
> replay-visible action order, and recorded async histories depend on the
> Python minor version: before upgrading it, drain in-flight instances or keep
> them on workers pinned to the original version. See the
> [async contract](docs/async-orchestrators.md) for supported operations and
> replay and upgrade guidance.

CHANGED

- A generator orchestrator whose first `yield` is not a `durabletask.Task`, such
as a bare `yield` or `yield [task]`, now fails on its first dispatch with a
`TypeError` ("The orchestrator generator yielded a non-Task object").
Previously a bare first `yield` left the instance pending indefinitely, and a
non-Task first yield scheduled its work and then failed later with an
`AttributeError`.

FIXED

- Synchronous `TaskHubGrpcClient` channel recovery now isolates failure tracking and
recreation triggers per SDK-owned channel so late outcomes from retired channels cannot
skew or re-trigger recovery on the active channel, and applies the replacement cooldown
only after the first channel replacement. See
[channel recovery](docs/supported-patterns.md#grpc-client-channel-recovery).
- The in-memory test backend now acquires entity locks in lock-set order
and defers non-owner calls and signals until the target lock is released.
Locks are owned by orchestration instance ID: a restarted instance can
reacquire its existing lock, and cleanup preserves locks whose owner is
still active. Entity backlog counts include waiting lock requests. By default,
entity queries exclude entities without application state, not entities with
queued work.
- Exponential backoff that exceeds `max_retry_interval` no longer fails the
orchestration with `OverflowError`; the retry continues at the configured cap.
Instances whose retries continue past the previous overflow point cannot be
replayed by earlier SDK versions, so keep them on upgraded workers until they
complete, including during a rollback.
- Async gRPC clients now recreate SDK-owned channels after consecutive transport
failures. A pending call or local cancellation does not reset the failure count,
and a long-poll timeout does not trigger recovery. Active calls drain on the
old channel; calls without a deadline may keep it open until cancelled or the
client is closed. See [channel recovery](docs/supported-patterns.md#grpc-client-channel-recovery).
- gRPC clients and workers now keep one cookie jar per client or worker and replay HTTP cookies
set by the backend, such as a load balancer's session-affinity cookie, on later calls. The jar
learns cookies from response headers and trailers, including a cookie that the backend sets only
on the work-item stream. It is shared across the channels and reconnects of one client or worker,
so follow-up calls can reach the same backend node. The jar keeps at most 20 cookies of 4096 bytes
each. Caller cookies are sent unchanged and take precedence. The SDK skips learned cookies that
would take the combined Cookie value over 4096 bytes. Cookie storage stays bounded as paths and
domains change, and domain cookies follow the channel's effective authority, including a TLS
target-name override. Async client interceptors can still cancel a pending long poll and use
either `read()` or async iteration on history streams. Caller-provided channels are unchanged.
- gRPC workers can opt into stream recovery for unconfirmed activity, entity,
and orchestration outcomes on backends that release deliveries on disconnect.
See [worker stream recovery](docs/supported-patterns.md#grpc-worker-stream-recovery).
- Python SDK spans now use the `Microsoft.DurableTask` OpenTelemetry instrumentation
scope. Update queries, dashboards, and collector filters that use the previous
`durabletask` scope.
- Activity and sub-orchestration `retry_timeout` decisions now use replay-safe
orchestration time, preventing retries from expiring solely because history is
replayed later. Retry calculations also accept timezone-aware timestamps.
Histories that recorded timeout failures based on wall-clock time can replay
differently; drain affected instances on the previous SDK before upgrading.
- Type discovery now recognizes `dict` / `Mapping` and `tuple` containers wrapping
reconstructable types (such as dataclasses and `from_json()`-capable types) via
`JsonDataConverter.can_reconstruct()`. Inbound activity and orchestrator inputs as
well as inferred activity return types annotated with these containers are now
automatically reconstructed into typed model instances without requiring an explicit
`return_type` override.

> [!WARNING]
> **Replay-breaking bug fix:** Container annotations involving `dict`, `Mapping`,
> or `tuple` wrapping reconstructable types, including nested annotations, now
> reconstruct orchestration inputs and inferred activity results by default.
> Existing instances that relied on raw dictionaries or lists can change behavior
> or fail replay with `NonDeterminismError`.
>
> Drain affected instances on the previous SDK, or keep their task hub on the
> previous SDK and use a separate task hub for new instances. Pin or lock the core
> `durabletask` dependency, including when using the Azure Managed provider.
> See [serialization and replay](docs/serialization.md) for supported types and
> compatibility guidance.

## v1.13.1

ADDED

- Added explicit account-wide and additional-account download scopes to
`BlobPayloadStoreOptions`, retaining the configured endpoint and container as
the default. Additional accounts require the configured token credential;
see [access scopes](docs/features.md#blob-payload-access-scopes).
- Added .NET-compatible `blob:v2` payload references containing the full Blob URL.
New uploads use v2; existing v1 references remain readable. Legacy v2 query
parameters and fragments are ignored, retaining configured authentication. Both formats follow
the configured payload access scopes. Older Python SDK versions cannot read v2;
see the [upgrade guidance](docs/features.md#cross-sdk-compatibility).

FIXED

- Azure Blob payload downloads now default to the configured endpoint and container.
Payload references and instance ID folders containing `.` or `..` path segments
now raise `ValueError` before accessing storage.
- Azure Blob payload operations no longer follow HTTP redirects.
- Worker response externalization now reports invalid Blob upload paths and
payload-size violations as non-retriable failures for orchestrations, activities,
and entity operations, preserving entity lock release and transient Storage
retries. Failed entity batches retain their original state and discard new actions.
- Compressed Blob payload uploads now set `Content-Encoding: gzip` for .NET/Go
interoperability. Downloads decode marked GZIP explicitly; legacy headerless
blobs retain their original compression-setting requirement. Upgrade all Python
readers before enabling new writers to avoid double decompression in older
readers; see the [compatibility guidance](docs/features.md#cross-sdk-compatibility).

> [!WARNING]
> Existing histories may contain references outside the configured payload
> access scopes or names with `.` or `..` path segments. These references now
> fail during replay and retrieval; aligning current configuration does not
> rewrite persisted tokens. Review retained references before upgrading; see
> the [migration guidance](docs/features.md#blob-payload-access-scopes).

## v1.13.0

ADDED

- Added `OrchestrationQuery.task_hub_names` to filter orchestration instances
by one or more task hubs.
- Added deterministic JSON-array serialization for sets and frozensets.
Generic set reconstruction is opt-in through `JsonDataConverter`; enabling it
for existing orchestrations can change replay behavior.

CHANGED

- Dropped Python 3.10 support. Python 3.11 or later is now required.
- Removed the obsolete PyPI `asyncio` backport dependency.
- Context managers now preserve subclass types in type checkers, including
Azure Managed clients and workers.
- Entity ID copy and pickle hooks now preserve subclass types in type checkers.
- Multiple task completion callback failures now raise the built-in
`ExceptionGroup`, preserving each exception and its traceback in memory and
the first callback error as the cause. A single callback failure is still
raised directly.

> [!WARNING]
> The aggregate exception type and message have changed. Orchestrations that
> branch on the old aggregate type or message can take a different path during
> replay; drain affected instances on the previous SDK or use a separate task
> hub for new instances.

FIXED

- Activity and sub-orchestration retry policies now honor
`failureDetails.isNonRetriable`, surfacing the failure immediately without
retrying. Existing histories that already retried such failures can replay
differently; drain affected instances on the previous SDK before upgrading.
- Grouped failures now retain nested exception messages, tracebacks, and notes
in failure details, including `ExceptionGroup` failures from task callbacks.
- Improved set and frozenset serialization performance and consistent JSON
object-key handling.
- `EntityInstanceId` is now hashable and has a diagnostic `repr`, allowing use
in sets and as dictionary keys. Entity IDs are now immutable.
- Oversized payloads now fail validation before any payload uploads or
replacements occur.
- Orchestrations that exceed the configured external payload storage limit now
fail without retrying and release their entity locks, allowing other callers to
progress. Transient payload-store failures remain retryable.
- Unexpected orchestration execution, result serialization, and teardown
failures no longer leave accepted work unfinished. Cancellation and
process-control signals retain their semantics.
- Orchestrator generators are now closed at the end of each dispatch, including
while waiting for durable work. `finally` blocks and context-manager exits can
run before orchestration completion and repeat across dispatches; see
[cleanup semantics](docs/supported-patterns.md#cleanup-in-orchestrator-finally-blocks).
- Async cancellation raised by generator teardown no longer replaces dispatch
responses or version-rejection abandonment.

## v1.12.0

ADDED

- Added Python 3.15 support.

FIXED

- Fixed `when_all` hanging when pending tasks are shared between groups or
appear multiple times in one group. Results preserve input order and duplicate
positions without scheduling additional activities. Completed `when_any` groups
stop observing losing children without disturbing other groups, and a throwing
completion callback no longer prevents other observers from being notified.

> [!WARNING]
> **Replay-breaking bug fix:** Shared nested races can select a different direct
> child during replay. For example, with `first = when_any([timer, work])` and
> `second = when_any([first, timer])`, timer completion now notifies `first`,
> allowing `second` to select `first` rather than `timer`. Existing downstream
> history can then fail replay with `NonDeterminismError`. Disjoint task groups
> are unchanged.
>
> Drain affected instances on the previous SDK, or keep their task hub on the
> previous SDK and use a separate task hub for new instances. Already-stuck
> instances may need deliberate recovery. Pin or lock the core `durabletask`
> dependency, including when using a provider. The coordinated provider releases
> require `durabletask` v1.12.0 or later and adopt this correction.

- Dataclasses with `init=False` fields now reconstruct as their declared type
instead of falling back to a raw dictionary when their generated constructor
cannot accept those fields. Handwritten constructors continue to receive
serialized non-init fields they accept as keywords, including through
`**kwargs`. Other non-init fields use defaults, default factories, or
`__post_init__` and may reset previously recorded values. Reconstruction must
be deterministic for replay; use an explicit `from_json()` hook to preserve
recorded state that the constructor cannot accept.
- Single-instance `purge_orchestration()` requests now explicitly target
orchestrations rather than entities in both synchronous and asynchronous clients.
- Timer callbacks no longer schedule additional long-timer chunks, retry
activities or sub-orchestrations, or resume orchestrator code after completion,
failure, termination, or continue-as-new. Work scheduled before the terminal
state is preserved.
- `continue_as_new(..., save_events=True)` now preserves the global arrival
order of unconsumed buffered external events across different event names,
instead of grouping carryover events by name.
- Fixed external events arriving after `continue_as_new(..., save_events=True)`
being lost to abandoned waits instead of carried into the next execution.
Events already delivered to live waits are not carried over, and
`save_events=False` still discards unprocessed events.

## v1.11.0

FIXED

- Asynchronous Azure Blob payload uploads and downloads no longer run gzip
compression or decompression on the calling event loop, keeping concurrent
async operations responsive during large transfers.
- Fixed nested `when_all` and `when_any` tasks leaving their enclosing composite
tasks waiting after completion. Patterns such as
`when_any([cancel, when_all(tasks)])` now complete correctly.

> [!WARNING]
> **Replay-breaking bug fix:** This correction can change the winner of a nested
> race when replaying an existing orchestration. For example, an inner
> `when_all` could previously finish without completing the enclosing
> `when_any`, allowing a later cancellation to win instead. If the orchestration
> already recorded downstream actions for that cancellation branch, replay with
> the corrected behavior can take a different branch and fail with
> `NonDeterminismError`. Ordinary, non-nested `when_all` and `when_any` usage is
> unchanged; not every nested-composite history is affected.
>
> Before upgrading, allow affected instances to finish on the previous SDK, or
> keep their task hub on the previous SDK and use a separate task hub for new
> instances. Instances already stuck because of this bug may need deliberate
> recovery rather than waiting to drain. Pin or lock the `durabletask` dependency
> while planning the transition, including when using it through a provider.

## v1.10.1

FIXED

- Activity tags, including `durabletask.displayName`, are now preserved across
retry attempts.

## v1.10.0

ADDED

- Added a `logger` parameter to `TaskHubGrpcClient`,
`AsyncTaskHubGrpcClient`, and `TaskHubGrpcWorker`. Applications can now
provide fully configured loggers without the SDK modifying their handlers,
formatter, level, filters, or propagation.
- Added `ExceptionPropertiesProvider` and the
`exception_properties_provider` worker option to attach portable custom
properties to activity, entity, and orchestration failures. Failure properties
and recursive inner failures are available through `FailureDetails`,
task-failure exceptions, orchestration state, and history.
- Added an optional timeout to filtered orchestration purges. Callers can now
limit a purge operation's duration and inspect `PurgeInstancesResult.is_complete`
for completed, partial, or backend-unknown completion status.
- Added `OrchestrationQuery.instance_id_prefix` to retrieve orchestration
instances whose IDs begin with a specified prefix.
- Added optional `reason` parameters to `TaskHubGrpcClient` and
`AsyncTaskHubGrpcClient` suspend and resume operations. The reason is now sent
to the backend with the lifecycle request.
- Added the optional `new_version` argument to
`OrchestrationContext.continue_as_new()` so continued orchestrations can switch
to a new version.

CHANGED

- Deprecated the `log_handler` and `log_formatter` parameters on
`TaskHubGrpcClient`, `AsyncTaskHubGrpcClient`, and `TaskHubGrpcWorker`.
Configure and pass a `logger` instead. These parameters will be removed in a
future major release.

FIXED

- Fixed `TaskHubGrpcWorker` leaving its background event loop unclosed after
shutdown, which could retain resources and emit delayed `ResourceWarning`
messages.

## v1.9.0

ADDED

- Added `OrchestrationContext.send_event()` for replay-safe, one-way event
delivery from an orchestration to another orchestration instance. During
replay, Python validates the target instance ID as well as the event name,
intentionally detecting target changes that DurableTask.Core does not.
- Added `emit_trace_spans=False` to `TaskHubGrpcWorker`,
`TaskHubGrpcClient`, and `AsyncTaskHubGrpcClient` for hosts that own Durable
Task lifecycle spans. In this propagate-only mode, W3C trace context remains
active and is propagated without emitting duplicate SDK lifecycle spans.
- Added asynchronous `AsyncScheduledTaskClient` / `AsyncScheduleClient` and
`AsyncExportHistoryClient` / `AsyncExportHistoryJobClient` APIs. Applications
using `AsyncTaskHubGrpcClient` can now manage scheduled tasks and history
export jobs without a synchronous client bridge.
- Added `FailureDetails.is_caused_by()` to check whether a task failure was caused by a given exception type, mirroring .NET's `TaskFailureDetails.IsCausedBy<T>()` and Java's `FailureDetails.isCausedBy()`. Passing an exception type performs a base-type-aware match (a failure caused by a subclass matches its base type) against exception classes already imported in the process; passing a string matches by qualified or unqualified name.
- Added a per-invocation dependency-resolution API to `durabletask.extensions.history_export` so any hosting model can supply the export client and writer without a process-global. The export activities now resolve their `HistoryExportContext` from a resolver invoked once per activity execution; new public building blocks are the `HistoryExportContextResolver` type, the pure activity bodies `run_list_terminal_instances(context, input)` and `run_export_instance_history(context, input)`, and the `build_activities(resolver)` factory. This lets host-driven, multi-process models (such as Azure Functions, where the process that starts an export job is not the worker that runs an export activity) inject dependencies lazily per invocation.

CHANGED

- Improved orchestration and entity execution performance by reducing replay
allocations, caching handler and entity-method signature metadata, and
serializing history-export events in a single pass. These changes reduce CPU
and memory overhead for long histories and high-frequency handlers without
changing serialized output or handler behavior.
- Importing `durabletask` no longer eagerly imports the worker implementation and its
dependencies (gRPC, protobuf, entities, serialization, OpenTelemetry). The public names
re-exported from the package — `ActivityWorkItemFilter`, `ConcurrencyOptions`,
`EntityWorkItemFilter`, `GrpcChannelOptions`, `GrpcRetryPolicyOptions`,
`LargePayloadStorageOptions`, `OrchestrationWorkItemFilter`, `PayloadStore`,
`VersioningOptions`, and `WorkItemFilters` — are now resolved on first use, so
`import durabletask` is substantially faster and loads far fewer modules. This
measurably reduces cold-start time for client-only applications, including those using
`durabletask.azuremanaged`, which shares the same `durabletask` namespace. All existing
import paths, `__all__`, `dir()`, and star-imports behave exactly as before.
- **Breaking:** `FailureDetails.error_type` — and the `errorType` value sent over the wire — is now the fully-qualified type name (`module.ClassName`, e.g. `builtins.ValueError`, `durabletask.task.TaskFailedError`) instead of the bare class name, matching the .NET and Java SDKs. Code that compared `error_type` against a bare name (for example `== "ValueError"`) must be updated to the qualified name or, preferably, switched to `FailureDetails.is_caused_by()`. Because this value is persisted and crosses the orchestration boundary, failures produced by older workers may still carry a bare name; `is_caused_by()` accepts both.
- **Breaking:** Retired the process-global history-export context. `durabletask.extensions.history_export.bind_context()` and `clear_context()` have been removed; the export activities now resolve their `HistoryExportContext` per invocation via a resolver captured at registration. `ExportHistoryClient.register_worker()` continues to wire this up automatically, so most callers are unaffected. Code that called `bind_context(HistoryExportContext(client, writer))` directly should instead register the activities with `durabletask.extensions.history_export.activities.register(worker, lambda: HistoryExportContext(client, writer))` (or a lazier resolver), or use `ExportHistoryClient.register_worker()`.

FIXED

- Fixed `AsyncTaskHubGrpcClient` failing during construction when no current
event loop was set. SDK-owned async gRPC channels are now created on first use,
binding them to the event loop that performs the RPC.
- Fixed the worker allocating one `asyncio` task per queued work item before applying the concurrency limit, which made memory use and event-loop scheduling overhead grow with the queue backlog during bursts. In-flight work item tasks are now bounded by the configured `ConcurrencyOptions` limits.
- Fixed input/output type discovery raising `TypeError: unhashable type` for handlers that are unhashable callables. A callable object registered through `add_named_activity()`, `add_named_orchestrator()`, or `add_named_entity()` is unhashable whenever its class defines `__eq__` without `__hash__` — most commonly a `@dataclass` with a `__call__` method, since dataclasses default to `eq=True`. Annotations on such handlers are now discovered normally instead of failing.

## v1.8.0

ADDED

- Added `TaskHubGrpcClient.rewind_orchestration()` to rewind a failed orchestration instance to its last known good state. Failed activity and sub-orchestration results are removed from the history and the orchestration replays from the last successful checkpoint, retrying only the failed work. The in-memory testing backend supports rewind as well.
- Added a `Task.result` property as a read-only alias for `Task.get_result()`.
- Exported `bind_context` and `clear_context` from `durabletask.extensions.history_export` for managing the ambient history-export context.

FIXED

- Fixed timers created with a timezone-aware `fire_at` datetime being compared against the orchestration's naive UTC clock, which could cause timers to fire at the wrong time. Timezone-aware fire times are now normalized to naive UTC before scheduling.
- Fixed the orchestration version being set from an unset `executionStarted.version` field. Presence is now checked with `HasField`, so `OrchestrationContext` no longer reports a version when none was provided.
- Fixed orchestrations failing with `OrchestrationStateError` when a `genericEvent` history event was replayed (for example, the marker the Durable Functions extension appends when rewinding an orchestration). Such informational events are now ignored during replay, matching the .NET worker.
- Fixed a lock-granted entity response over the legacy entity protocol raising while trying to deserialize an empty operation result. Lock-granted events no longer attempt result deserialization.
- Fixed `task.when_all()` failing fast when one of its child tasks failed. It now waits for every child task to complete before surfacing the first failure, matching the semantics of .NET's `Task.WhenAll`.
- Fixed workers stopping permanently when the server reset the `GetWorkItems`
  stream. Workers now reconnect after a peer cancellation and still exit normally
  when stopped.

## v1.7.2

FIXED

- Fixed history export failing for orchestrations that completed with an error. Events carrying failure information (orchestration completion, activity failure, sub-orchestration failure, and entity operation failure) were not JSON-serializable, causing the `durabletask.extensions.history_export` module to raise `TypeError: Object of type FailureDetails is not JSON serializable`. `FailureDetails` now serializes to a JSON object with `message`, `error_type`, and `stack_trace` fields.

## v1.7.1

ADDED

- Added `OrchestrationContext.parent_instance_id`, which returns the instance ID of the parent orchestration for a sub-orchestration, or `None` for a top-level orchestration.

CHANGED

- Changed the default large-payload externalization threshold (`LargePayloadStorageOptions.threshold_bytes`) from 900,000 bytes to 262,144 bytes (256 KiB), matching the .NET SDK default. Behavioral change (not source/binary breaking): payloads larger than 256 KiB are now externalized by default.

FIXED

- Fixed `OrchestrationContext.call_entity` not propagating entity operation failures when running under the legacy entity protocol (used by the Azure Functions Durable extension). A failed entity operation now raises `TaskFailedError` in the calling orchestration instead of silently completing, matching the behavior of the current entity protocol and the .NET SDK.
- Fixed `OrchestrationContext.call_entity` returning a double-encoded result under the legacy entity protocol. The entity's return value was left as a raw serialized JSON string (for example, a returned string arrived with extra quotes and dicts/lists arrived as strings); it is now fully deserialized and coerced to the requested `return_type`, matching the current entity protocol.
- Fixed unbounded growth of the internal entity request/lock tracking maps when using entities over the legacy entity protocol. Entries are now released as each response is handled, reducing memory use in long-running orchestrations that call or lock entities.
- Fixed schedules created with `durabletask.scheduled` not appearing in the Durable Task Scheduler dashboard. The schedule entity state is now persisted in a format compatible with the .NET SDK: the `status` is serialized as its numeric enum value, the `interval` as a .NET `TimeSpan` string, and the `orchestration_input` as a JSON-encoded string, all using .NET property names, so the dashboard can read it without a JSON deserialization error.

## v1.7.0

ADDED

- Added `durabletask.scheduled`, a recurring schedule feature built on durable
  entities. Use `worker.configure_scheduled_tasks()` to enable it on a worker,
  then manage schedules from the client via `ScheduledTaskClient` (and the
  per-schedule `ScheduleClient`). Supports creating, describing, listing,
  updating, pausing, resuming, and deleting schedules with configurable
  `interval`, `start_at`, `end_at`, and `start_immediately_if_late` options.
- Added an optional `signal_time` parameter to `EntityContext.signal_entity`
  and `DurableEntity.signal_entity`, allowing an entity signal to be scheduled
  for future delivery.
- Added an optional `signal_time` parameter to `OrchestrationContext.signal_entity`
  and to the client `signal_entity` methods (sync and async), allowing entity
  signals to be scheduled for future delivery from orchestrations and clients.
- Added a pluggable `DataConverter` (`durabletask.serialization`) accepted by
  `TaskHubGrpcWorker`, `TaskHubGrpcClient`, and `AsyncTaskHubGrpcClient` via a
  `data_converter` argument. Every payload boundary (inputs, outputs, events,
  custom status, entity state) routes through it, so one converter controls how
  Python values become JSON and how they are reconstructed. The default
  `JsonDataConverter` preserves existing behavior, so a custom converter (for
  example one backed by pydantic) is fully opt-in.
- Custom objects can participate in serialization by exposing a `to_json()`
  method and a `from_json(value)` classmethod. Both are honored recursively, so
  nested custom objects round-trip through their own hooks.
- Payloads are reconstructed into a caller-supplied type — dataclasses
  (including nested fields), `from_json()`-capable types, and `enum.Enum`
  members, recursing through `list`, `dict`, `tuple`, and `Optional`/`Union`
  hints. The type comes from a function's annotations, from an explicit
  `return_type` on `call_activity` / `call_sub_orchestrator` / `call_entity`
  (or `data_type` on `wait_for_external_event`), or from the typed accessors
  `get_input()` / `get_output()` / `get_custom_status()` on
  `client.OrchestrationState` and `EntityMetadata.get_typed_state(...)`. It is
  never inferred from the payload. Which annotated types are eligible is decided
  by the converter via the overridable `DataConverter.can_reconstruct(...)`; a
  custom converter can override it to recognize its own types (for example
  `pydantic.BaseModel` subclasses).

CHANGED

- Custom objects (dataclasses, `SimpleNamespace`, namedtuples) are now
  serialized as plain JSON. Decoding such a payload *without* a type hint now
  yields a plain `dict` (previously a `SimpleNamespace`; a namedtuple now
  round-trips as a JSON array). To get the original type back, supply a type via
  one of the mechanisms above. Payloads produced by older SDK versions still
  deserialize — including into a `SimpleNamespace` when no type is supplied — so
  in-flight orchestrations continue to replay across an upgrade.
- JSON serialization failures now raise a `TypeError` that chains the original
  error (`__cause__`) and names the offending type.
- `EntityContext.get_state()` / `DurableEntity.get_state()` now return a freshly
  reconstructed value on every call rather than a reference to a single cached
  object. This changes v1.6.0 behavior: mutating the returned value in place no
  longer affects persisted state — write it back with `set_state()`. State is
  also serialized eagerly at `set_state()` time, so a non-serializable value
  fails inside the operation (which rolls back) instead of after the batch has
  run.

FIXED

- Falsy entity states (`0`, `""`, `[]`, `{}`) are no longer dropped when an
  entity batch is persisted. Previously a falsy current state was treated as
  "no state" and written as `None`, effectively deleting it; only an actual
  `None` state now clears the persisted entity state.

DEPRECATED

- `durabletask.internal.shared.to_json` and `durabletask.internal.shared.from_json`
  are deprecated and now emit a `DeprecationWarning`. Use a
  `durabletask.serialization.DataConverter` (for example the default
  `JsonDataConverter`) instead. The functions continue to work for backwards
  compatibility.

BREAKING CHANGES (no runtime impact for typical users)

Most of these are type-level only: because the package ships `py.typed`,
consumers running strict type checkers (pyright/mypy) — or subclassing the
public abstract types — may need to update their code. The constructor change
below also affects callers who *directly* construct the named classes, which is
uncommon since they are normally handed to you by the SDK.

- `OrchestrationContext.call_activity`, `call_sub_orchestrator`, `call_entity`,
  and `wait_for_external_event` gained new keyword-only parameters
  (`return_type` / `data_type`). Subclasses overriding these methods should add
  the parameter to match the base signature.
- `EntityContext` and `EntityMetadata` (and its `from_entity_metadata` /
  `from_entity_response` factories) now require a `data_converter` argument.
  These objects are normally constructed by the SDK — you receive an
  `EntityContext` in an entity function and an `EntityMetadata` from the client —
  so this only affects code that constructs them directly.

## v1.6.0

ADDED

- Added overridable activity-dispatch hooks `_on_activity_execution_started`
  and `_on_activity_execution_completed` on `TaskHubGrpcWorker`, invoked
  immediately before each activity runs and in a `finally` after it completes
  or fails. Subclasses can override these to observe in-flight activity
  execution (for example, to track the number of activities currently
  running).
- Added `durabletask.extensions.history_export` for exporting the event history of
  terminal orchestrations to an external destination. Includes
  `ExportHistoryClient`, a per-job `ExportHistoryJobClient` returned by
  `get_job_client(...)`, and `list_jobs(...)` for enumerating jobs by status
  or last-modified window. Ships with a bundled `AzureBlobHistoryExportWriter`
  (installed with `pip install durabletask[history-export-azure]`) and a
  `HistoryWriter` protocol for plugging in custom destinations. Supports both
  `ExportMode.BATCH` (export a window and complete) and `ExportMode.CONTINUOUS`
  (tail terminal instances indefinitely until stopped via `delete_job`).
  Exported blobs are self-describing: each blob carries an explicit
  `schema_version`, the orchestration's `OrchestrationState` metadata, and
  the full ordered event list. Blob names are a lowercase-hex SHA-256 of
  ``{last_updated_at}|{instance_id}`` with the format extension appended
  (matches the .NET `ExportInstanceHistoryActivity` naming scheme), so
  re-exporting an instance after a later terminal update lands at a new
  blob path rather than overwriting the previous one, and instance IDs
  that differ only by `/` no longer collide. Each exported blob also
  carries `{"instance_id": <id>}` as destination-side metadata (the Azure
  writer persists this as Azure Blob metadata) so consumers can scan a
  container without parsing each blob body. The export workflow retries each instance up
  to 3 times with exponential backoff (15s/30s/60s), retries failed batches
  up to 3 times, caps in-flight exports via `max_parallel_exports`
  (default 32), continues-as-new every 5 page cycles to bound orchestrator
  history while preserving cumulative totals across continue-as-new segments,
  and re-fetches entity state at the top of every page loop so
  external delete or mark-failed signals stop the orchestrator cleanly.
  Empty-page BATCH checkpoints no longer reset the persisted resume cursor,
  and duplicate `mark_failed` signals are now idempotent no-ops when a job
  is already failed to reduce transition-noise logs.
  `delete_job` actively tears the job down: it clears the entity state,
  terminates the driving orchestrator, waits briefly for it to settle, and
  purges its orchestration history so a re-created job with the same ID
  starts from a clean slate. Per-instance exports refuse to write a blob
  when the target instance has been purged or has re-entered a non-terminal
  state, surfacing the skipped instance as a per-batch failure.
  Job state lives in a durable entity with an explicit state-transition
  matrix (ACTIVE / COMPLETED / FAILED); invalid transitions raise
  `ExportJobInvalidTransitionError`. Persisted entity state uses a
  versioned, schema-stable JSON shape (`STATE_SCHEMA_VERSION`) with no
  embedded Python type metadata. Each export job's driving orchestrator
  uses a deterministic instance ID (`export-job-{job_id}`, exposed via
  `orchestrator_instance_id_for(...)`) so callers can correlate a job ID
  with its orchestrator for logging, monitoring, and restart.

## v1.5.0

BREAKING CHANGES (type-level only — no runtime impact for typical users)

These changes do not alter runtime behavior for clients or activity/orchestrator
authors, but because the package ships `py.typed`, consumers running strict type
checkers (pyright/mypy) against their own code — or subclassing the public
abstract types — may see new type-check errors and need to update their
overrides:

- `OrchestrationContext.create_timer` now returns the specific `TimerTask` type
  (was `CancellableTask`)
  ([#93](https://github.com/microsoft/durabletask-python/issues/93)).
- `OrchestrationContext.wait_for_external_event` now returns `CancellableTask[Any]`
  (was a bare `CancellableTask`).
- `WhenAnyTask` is now generic; `when_any(tasks: Sequence[Task[T]])` returns
  `WhenAnyTask[T]` for better static inference of the completing child task
  ([#94](https://github.com/microsoft/durabletask-python/issues/94)).
  `CompositeTask.on_child_completed` now takes `Task[Any]`.
- `TaskHubGrpcWorker.add_activity` / `add_entity` (and the internal registry
  methods) now require `Activity[Any, Any]` / `Entity[Any, Any]` instead of the
  bare `Activity` / `Entity` aliases.
- `OrchestrationContext.call_entity` / `signal_entity` `input` parameter widened
  from `TInput | None` to `Any` (Liskov-safe for callers; subclass overrides
  using the old narrower type will be flagged).
- gRPC client interceptors now use the public `grpc.ClientCallDetails` /
  `grpc.aio.ClientCallDetails` types instead of private internal namedtuples;
  custom interceptor subclasses should retype their override parameters.
- These changes also broadly improve generic type-safety hints throughout the
  SDK ([#92](https://github.com/microsoft/durabletask-python/issues/92)).

ADDED

- Added context-manager support (`__enter__` / `__exit__`) to
  `TaskHubGrpcClient` so it can be used with `with` statements, mirroring the
  existing `AsyncTaskHubGrpcClient` async-context-manager support and the
  `TaskHubGrpcWorker` pattern. `DurableTaskSchedulerClient` inherits this
  behavior automatically. `__exit__` delegates to `close()`, so the
  resiliency-aware teardown (in-flight recreate thread join, retired-channel
  timer cancellation, and SDK-owned channel cleanup) runs unchanged through the
  new `with` path.
- Added `ReplaySafeLogger` and `OrchestrationContext.create_replay_safe_logger()`
  for suppressing duplicate log messages during orchestrator replay
- Added `GrpcChannelOptions` and `GrpcRetryPolicyOptions` for configuring
  gRPC transport behavior, including message-size limits, keepalive settings,
  and channel-level retry policy service configuration.
- Added optional `channel` and `channel_options` parameters to
  `TaskHubGrpcClient`, `AsyncTaskHubGrpcClient`, and `TaskHubGrpcWorker` to
  support pre-configured channel passthrough and low-level gRPC channel
  customization.
- Added `GrpcWorkerResiliencyOptions` and `GrpcClientResiliencyOptions`, plus
  `resiliency_options` constructor parameters on `TaskHubGrpcClient`,
  `AsyncTaskHubGrpcClient`, and `TaskHubGrpcWorker`, to configure hello
  deadlines, silent-disconnect detection, reconnect backoff, and channel
  recreation thresholds for SDK-managed gRPC connections.
- Added `get_orchestration_history()` and `list_instance_ids()` to the sync
  and async gRPC clients.
- Added in-memory backend support for `StreamInstanceHistory` and
  `ListInstanceIds` so local orchestration tests can retrieve history and page
  terminal instance IDs by completion window.

CHANGED

- `when_any` now copies its input into a new list (`WhenAnyTask(list(tasks))`).
  Previously the task aliased the caller's list, so mutating it after
  construction was visible inside the task; that side effect no longer occurs.

FIXED

- Fixed `EntityInstanceId.__lt__` infinite recursion when compared against a
  non-`EntityInstanceId` operand. It now returns `NotImplemented`, so mixed-type
  comparisons raise `TypeError` cleanly instead of recursing.
- Improved `TaskHubGrpcWorker` recovery from stale or disconnected gRPC streams
  so configured hello timeouts apply on fresh connections, received work resets
  failure tracking, SDK-owned channels are refreshed and cleaned up safely, and
  caller-owned channels are never recreated or closed during reconnects.
- Fixed `TaskHubGrpcWorker` so in-flight and queued work item completions keep
  draining across graceful gRPC stream resets and worker shutdown before the
  worker retires an SDK-owned channel.
- Improved sync and async gRPC clients so repeated transport failures recreate
  SDK-owned channels, while long-poll deadlines, successful replies, and
  application-level RPC errors do not trigger unnecessary channel replacement.
- Fixed `TaskHubGrpcClient.close()` so explicit sync client shutdown now closes
  any previously retired SDK-owned gRPC channels immediately instead of waiting
  for the delayed cleanup timer.

## v1.4.0

ADDED

- Added large payload externalization support for automatically
  offloading oversized orchestration payloads to Azure Blob Storage.
  Install with `pip install durabletask[azure-blob-payloads]`.
  Pass a `BlobPayloadStore` to the worker and client via the
  `payload_store` parameter.
- Added `durabletask.extensions.azure_blob_payloads` extension
  package with `BlobPayloadStore` and `BlobPayloadStoreOptions`
- Added `PayloadStore` abstract base class in
  `durabletask.payload` for custom storage backends
- Added `durabletask.testing` module with `InMemoryOrchestrationBackend` for testing orchestrations
  without a sidecar process
- Added `AsyncTaskHubGrpcClient` for asyncio-based applications using `grpc.aio`
- Added `DefaultAsyncClientInterceptorImpl` for async gRPC metadata interceptors
- Added `get_async_grpc_channel` helper for creating async gRPC channels
- Added orchestration restart client support
- Added batch client actions for purge and query operations across orchestrations and entities
- Added worker work item filtering support
- Added new `work_item_filtering` sample
- Improved distributed tracing support with full span coverage for orchestrations, activities,
  sub-orchestrations, timers, and events

CHANGED

- Improved timer scheduling behavior for orchestrator timers

FIXED:

- Fix unbound variable in entity V1 processing
- Fixed `compute_next_delay` returning `None` when `max_retry_interval` is not set
- Fixed multiple entity-related bugs across ID parsing and failure handling

## v1.3.0

ADDED

- Allow entities with custom names

CHANGED

- Allow task.fail() to be called with Exceptions
- Update type-hinting for Task return sub-types
- Add/update type-hinting for various worker methods

## v1.2.0

ADDED:

- Added new_uuid method to orchestration clients allowing generation of replay-safe UUIDs.
- Added ProtoTaskHubSidecarServiceStub class to allow passing self-generated stubs to worker
- Added support for new event types needed for specific durable backend setups:
  - orchestratorCompleted
  - eventSent
  - eventRaised modified to support entity events

CHANGED:

- Added py.typed marker file to durabletask module
- Updated type hinting on EntityInstanceId.parse() to reflect behavior
- Entity operations now use UUIDs generated with new_uuid

FIXED:

- Mismatched parameter names in call_entity/signal_entity from interface

## v1.1.0

ADDED:

- Allow retrieving entity metadata from the client, with or without state

## v1.0.0

ADDED:

- Allow calling sub-orchestrators by name
- Abandon workitems if unhandled exception occurs in client

CHANGED:

- Improve execution logging
- Supported Python versions are now 3.10- 3.14. Python 3.9 is end of life and has been removed.

FIXED:

- Reduce exposure of Entity context internally

## v0.5.0

- Added support for Durable Entities

## v0.4.1

- Fixed an issue where orchestrations would still throw non-determinism errors even when versioning
  logic should have prevented it

## v0.4.0

- Added support for orchestration and activity tags
- Added support for orchestration versioning and versioning logic in the worker

## v0.3.0

ADDED

- Added `ConcurrencyOptions` class for fine-grained concurrency control with separate limits for
  activities and orchestrations. The thread pool worker count can also be configured.

FIXED

- Fixed an issue where a worker could not recover after its connection was interrupted or severed

## v0.2.1

ADDED

- Added `set_custom_status` orchestrator API
  ([#31](https://github.com/microsoft/durabletask-python/pull/31)) - contributed by
  [@famarting](https://github.com/famarting)
- Added `purge_orchestration` client API
  ([#34](https://github.com/microsoft/durabletask-python/pull/34)) - contributed by
  [@famarting](https://github.com/famarting)
- Added new `durabletask-azuremanaged` package for use with the [Durable Task
  Scheduler](https://learn.microsoft.com/azure/azure-functions/durable/durable-task-scheduler/durable-task-scheduler)
  - by [@RyanLettieri](https://github.com/RyanLettieri)

CHANGED

- Protos are compiled with gRPC 1.62.3 / protobuf 3.25.X instead of the latest release. This ensures
  compatibility with a wider range of grpcio versions for better compatibility with other packages /
  libraries ([#36](https://github.com/microsoft/durabletask-python/pull/36)) - by
  [@berndverst](https://github.com/berndverst)
- Http and grpc protocols and their secure variants are stripped from the host name parameter if
  provided. Secure mode is enabled if the protocol provided is https or grpcs
  ([#38](https://github.com/microsoft/durabletask-python/pull/38)) - by
  [@berndverst](https://github.com/berndverst)
- Improve ProtoGen by downloading proto file directly instead of using submodule
  ([#39](https://github.com/microsoft/durabletask-python/pull/39) - by
  [@berndverst](https://github.com/berndverst)

CHANGED

- Updated `durabletask-protobuf` submodule reference to latest

## v0.1.1a1

ADDED

- Add recursive flag in terminate_orchestration to support cascade terminate
  ([#27](https://github.com/microsoft/durabletask-python/pull/27)) - contributed by
  [@shivamkm07](https://github.com/shivamkm07)

## v0.1.0

ADDED

- Retry policies for activities and sub-orchestrations
  ([#11](https://github.com/microsoft/durabletask-python/pull/11)) - contributed by
  [@DeepanshuA](https://github.com/DeepanshuA)

FIXED

- Fix try/except in orchestrator functions not being handled correctly
  ([#21](https://github.com/microsoft/durabletask-python/pull/21)) - by
  [@cgillum](https://github.com/cgillum)
- Updated `durabletask-protobuf` submodule reference to latest distributed tracing commit - by
  [@cgillum](https://github.com/cgillum)

## v0.1.0a5

ADDED

- Adds support for secure channels ([#18](https://github.com/microsoft/durabletask-python/pull/18))
  - contributed by [@elena-kolevska](https://github.com/elena-kolevska)

FIXED

- Fix zero argument values sent to activities as None
  ([#13](https://github.com/microsoft/durabletask-python/pull/13)) - contributed by
  [@DeepanshuA](https://github.com/DeepanshuA)

## v0.1.0a3

ADDED

- Add gRPC metadata option ([#16](https://github.com/microsoft/durabletask-python/pull/16)) -
  contributed by [@DeepanshuA](https://github.com/DeepanshuA)

CHANGED

- Removed Python 3.7 support due to EOL
  ([#14](https://github.com/microsoft/durabletask-python/pull/14)) - contributed by
  [@berndverst](https://github.com/berndverst)

## v0.1.0a2

ADDED

- Continue-as-new ([#9](https://github.com/microsoft/durabletask-python/pull/9))
- Support for Python 3.7+ ([#10](https://github.com/microsoft/durabletask-python/pull/10)) -
  contributed by [@DeepanshuA](https://github.com/DeepanshuA)

## v0.1.0a1

Initial release, which includes the following features:

- Orchestrations and activities
- Durable timers
- Sub-orchestrations
- Suspend, resume, and terminate client operations
