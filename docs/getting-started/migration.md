# Migrating to the single-object API

The 0.4 API changes are breaking. Calls from earlier releases and earlier 0.4
checkouts must be updated; legacy signatures and mapping inputs are not retained.
The operation snippets below assume an already-started manager and application
work functions.

## Manager and requirements

Move constructor options into `ResourceConfig` (or omit it to use the defaults)
and construct a `WorkloadRequirements` for workload-sized capacity queries:

```python
from resourcera import ResourceConfig, ResourceManager, Scope, WorkloadRequirements

config = ResourceConfig(scope=Scope.MACHINE, max_concurrency=64)
manager = ResourceManager(config)
requirements = WorkloadRequirements(cpu=2.0, memory="2GB")
```

For example, replace `ResourceManager(scope="machine")` with the configuration
above and replace `manager.capacity({"memory": "2GB"})` with
`manager.capacity(requirements)`. Await the capacity call while the manager is
running. `manager.capacity()` without requirements remains available for general
headroom and never reports a `max_concurrency`; see
[Workloads and capacity](../guide/capacity.md). A custom inventory store also
moves to `ResourceConfig(inventory_store=...)`.

## Admission and reservations

Put each operation's requirements, waiting behavior and reservation options into
its request object:

```python
from resourcera import AdmissionRequest, ReservationRequest

admission = AdmissionRequest(requirements=requirements, wait=True)
reservation = ReservationRequest(
    requirements=requirements, lease_id="worker-001", wait=True, auto_renew=True
)

async with manager.admission(admission) as decision:
    await execute_workload()

lease = await manager.reserve(reservation)
try:
    await execute_workload()
finally:
    await manager.release(lease)
```

Replace old calls such as `manager.admission(requirements, wait=True)` and
`manager.reserve(requirements, lease_id="worker-001")` with the forms above.
Omitting a request timeout uses the configured default; explicitly passing
`None` means indefinite waiting. A positive finite timeout is a deadline, not
a heartbeat interval.

## Local and remote concurrency

Use `ConcurrencyRecommendationRequest` for a recommendation and
`AdaptiveConcurrencyRequest` for an adaptive controller. The previous
`wait_timeout_seconds` controller argument is now `permit_timeout_seconds`;
`admission_wait_timeout_seconds` is now `admission_timeout_seconds`. Both
support omitted, `None`, and positive finite values independently.

```python
from resourcera import (
    AdaptiveConcurrencyRequest,
    ConcurrencyRecommendationRequest,
    RemoteConcurrencyConfig,
    RemoteOverloadFeedback,
    RemoteSuccessFeedback,
    SyncCall,
)

recommendation = await manager.recommend_concurrency(
    ConcurrencyRecommendationRequest(requirements=requirements, max_concurrency=32)
)
controller = manager.adaptive_concurrency(
    AdaptiveConcurrencyRequest(requirements=requirements, max_concurrency=32)
)
async with controller:
    result = await controller.run_sync(
        SyncCall(executor=executor, function=blocking_function, args=(argument,))
    )

async with manager.remote_concurrency(
    RemoteConcurrencyConfig(key="payment-api", initial_concurrency=4, max_concurrency=32)
) as remote:
    remote.report_success(RemoteSuccessFeedback(latency_seconds=0.1))
    remote.report_overload(RemoteOverloadFeedback(status_code=429, retry_after="2"))
```

`SyncCall` holds live Python objects and is not JSON-serializable. Its argument
tuple is frozen, but objects inside that tuple remain caller-owned references.
Remote concurrency remains separate from local resource admission. See the
[adaptive](../guide/concurrency.md) and
[remote](../guide/remote-concurrency.md) guides for lifecycle and ownership.

## Immutability and serialization

Configuration and request attributes are frozen; `model_copy(update=...)`
validates updates. Omitted timeout fields stay omitted during JSON serialization,
while explicit `None` serializes as `null`. The runtime-only `inventory_store`
is excluded from configuration serialization and remains shared by reference
even in deep copies.

Snapshot and result attributes are frozen, but dictionaries inside result models
are mutable for normal serialization. Leases and controller-state results contain
detached copies: mutating those dictionaries does not change library-owned state.
