# Python runtime compatibility and orchestration replay

This guide applies to the core `durabletask` SDK, the `durabletask.azuremanaged`
provider, and `azure-functions-durable` 2.x, for generator orchestrators and
[async orchestrators](async-orchestrators.md) where supported.

## Three different kinds of compatibility

- **Supported Python versions** describe the interpreters on which a release
  can be installed and used. See the [Python requirements](../README.md#python-requirements)
  and the package's release metadata.
- **SDK API compatibility** concerns whether code calling public SDK APIs
  continues to work after an SDK upgrade.
- **Replay compatibility** means that existing recorded orchestration history
  can be replayed by the upgraded environment without changing the durable
  decisions that history represents.

The first two do not imply the third. On each dispatch, the SDK runs the
orchestrator again and consumes previously recorded events. Its local
variables are reconstructed rather than restored as a suspended Python
frame. Code must reproduce the durable action order, activity and
sub-orchestration names, inputs, timers, event consumption and other decisions
required by the recorded history.

The replay environment includes the interpreter implementation and version,
the SDK and its dependencies, the application code and configuration, and the
serialization mode, converters, annotations and hooks. An interpreter upgrade
can remove an API, but it can also change the behavior of a familiar API with
no change to the program's source. See
[Serialization and replay](serialization.md) for payload compatibility.

## Example: a deterministic computation changes

Even ordered inputs and a calculation with no I/O, randomness, or wall-clock
access can change after upgrading Python. Consider this generator orchestrator:

```python
from durabletask import task


def reconcile(ctx: task.OrchestrationContext, _):
    balance = sum([1e16, 1.0, -1e16])
    if balance == 0.0:
        result = yield ctx.call_activity("close_order")
    else:
        result = yield ctx.call_activity("review_order", input=balance)
    return result
```

On ordinary CPython 3.11 builds, the floating-point sum produces `0.0`; on
CPython 3.12, it produces `1.0`, due to the improved floating-point summation
algorithm. To see the difference, run the following with each interpreter:

```python
print(sum([1e16, 1.0, -1e16]))
```

Python 3.14 also improved summation of complex values. These changes are
documented in the [Python sum reference](https://docs.python.org/3/library/functions.html#sum).
They are examples, not an exhaustive list of runtime changes.

If a 3.11 worker recorded a `close_order` action and a 3.12 worker replays
that decision, the newer interpreter may instead try to schedule
`review_order`. The code still runs, but the recorded decision no longer
matches. Even if a particular change is not rejected as nondeterministic,
the replayed calculation or its payload may differ from the original.

For new workflows, put computations whose implementation may change in an
activity and use its recorded result to make durable decisions. Keep activity
side effects idempotent. Do not simply move an existing calculation into a new
activity in an active orchestration: that can change the recorded action
sequence. Use the migration options below.

## Async orchestrators

The same replay requirements apply to coroutine authoring. In addition,
changes to standard-library task scheduling can affect the order in which
concurrent branches schedule durable actions.

For a coroutine operand and a positive timeout, Python 3.11
[`asyncio.wait_for()`](https://github.com/python/cpython/blob/3.11/Lib/asyncio/tasks.py)
wraps the coroutine in another task, whereas Python 3.12
[awaits the operand inline](https://github.com/python/cpython/blob/3.12/Lib/asyncio/tasks.py)
inside a timeout scope. This can change the relative order of durable action
creation in concurrent branches. The SDK's async context does not normalize
arbitrary standard-library scheduling across interpreter versions. Follow the
[async authoring contract](async-orchestrators.md) for supported composition,
timeouts, cancellation and dispatch-local cleanup.

## Upgrade options for existing instances

Choose a deployment strategy based on the histories still present:

- **Drain on the current environment.** Stop starting affected instances,
  but keep compatible workers available for pending timers, events and
  activities until all affected instances reach a terminal state. Then
  deploy the new environment and resume intake.
- **Isolate old and new executions.** Keep old instances on workers built
  from the pinned old environment; route new instances to an isolated
  worker pool or separate task hub using the new environment. Ensure new
  workers cannot receive the incompatible old history and retain compatible
  workers until the old instances finish.
- **Explicit version routing.** Where the backend and deployment support it,
  use [orchestration versioning](features.md#orchestration-versioning) and
  worker routing to keep each instance with compatible code and runtime.
  The core SDK's strict matching plus rejection/abandonment for incompatible
  versions can be part of this strategy when compatible workers still exist.
  Merely changing a version label does not recreate old interpreter behavior.
  A worker that rejects an instance does not complete it; an eligible worker
  must still process that history.

A rolling deployment with a mixture of runtimes against a shared task hub is
not safe merely because both are supported. A resumed dispatch may land on
either worker. Updating all workers at once removes the mixed-runtime race
but does not repair an incompatible existing history. A rollback also needs
compatible histories: new-runtime instances might not replay on old workers.

`continue_as_new()` creates a fresh history generation and can provide a
migration boundary. The existing generation must replay correctly to reach
that call first. Establish the boundary using the compatible environment.
Confirm that the resulting generation and its carried input, events, version
and routing can be processed by the new environment before switching workers.
Do not treat starting a new generation as an automatic runtime migration.

### Azure Functions deployments

For Azure Functions Durable, pin the Python interpreter selected by the
Function App's hosting plan/runtime configuration, not merely the Python
version on the machine performing the deployment. Verify the actual Python
version on the deployed worker. Lock and deploy the complete dependency graph,
including `azure-functions-durable`, its core SDK dependency and serializer
configuration; a major-version range alone is not a lock.

See [Functions Python versions](https://learn.microsoft.com/azure/azure-functions/functions-reference-python)
and the [provider migration guide](../azure-functions-durable/MIGRATION_GUIDE.md).
Plan for hosting platform support and lifecycle constraints instead of assuming
an old interpreter will be available indefinitely. If you use distinct apps,
slots or deployment rings, verify their task hub and storage settings as well
as routing. A slot swap or rolling restart does not by itself isolate existing
orchestration histories.

For self-hosted core and Azure Managed workers, retain reproducible deployment
artifacts (for example, immutable container image digests and locked
dependencies). Ensure all eligible workers for an existing instance run a
compatible artifact.

## Pre-upgrade checklist

1. Identify affected task hubs, instance versions and nonterminal instances.
   Record the interpreter implementation and full version, OS/container image,
   exact SDK and transitive dependency versions, application revision and
   serialization configuration.
2. Read interpreter, SDK, provider and dependency release notes. Pay attention
   to changes in calculations, collection/order semantics, async scheduling,
   data reconstruction, error handling and removed APIs. Review each package's
   changelog for replay warnings; not every minor or patch release is safe.
3. Make representative existing histories available in a controlled test
   environment. Include in-flight generations with pending timers, events,
   failed/retried activities, sub-orchestrations, serialized custom values,
   concurrent branches and continue-as-new boundaries where applicable.
   Treat history payloads as sensitive data.
4. Validate those histories with the new code and proposed interpreter and
   dependency set, using the actual replay executor/provider in a test
   environment. Compare action order, names, inputs and payloads, timers,
   event consumption, failures and results. Ensure replay does not execute
   real external side effects. A fresh instance or a unit test that only
   exercises the new runtime does not establish recorded-history compatibility.
5. Choose drain, isolation or version routing as above; test the rollout and
   rollback paths with those histories. Keep a compatible deployment available
   for old instances, and confirm actual worker environments after deployment.
6. Monitor orchestration failures and nondeterminism errors during the rollout.
   Retire the old environment only when no remaining instance requires it.

## Troubleshooting replay differences after upgrading

If an existing instance begins failing with a nondeterminism error or produces
different decisions following an upgrade, compare the history and worker logs
against the runtime, dependencies, application revision and converter settings
that created that history. Locate the first divergent action rather than only
the final exception. A nondeterminism error is not proof of an interpreter
change: application and dependency changes are also common causes.

Preserve the original history and diagnostic evidence. Stop routing affected
instances to incompatible workers; route them to the compatible environment if
available. Reproduce the mismatch in isolation before deciding whether to
drain or migrate. Repeated retries on the incompatible environment, editing
recorded history, or simply redeploying the newer runtime is not an appropriate
repair. If a compatible environment is no longer available, assess the
instance-specific recovery options and business-side idempotency before
terminating or replacing any instance.
