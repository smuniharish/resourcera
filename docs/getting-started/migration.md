# Migrating to the single-object API

This guide covers breaking API changes in 0.5.0 and 0.5.1. When upgrading from
0.5.0, update capacity queries, lease inspection, renewal and release, and local
and remote feedback calls. Also remove the fixed configuration settings listed
below. Legacy signatures and mapping inputs are not retained.
The operation snippets below assume an already-started manager and application
work functions.

## Manager and requirements

Move constructor options into `ResourceConfig` (or omit it to use the defaults)
and construct a `WorkloadRequirements` for workload-sized capacity queries:

```python
from resourcera import CapacityRequest, ResourceConfig, ResourceManager, Scope, WorkloadRequirements

config = ResourceConfig(scope=Scope.MACHINE, max_concurrency=64)
manager = ResourceManager(config)
requirements = WorkloadRequirements(cpu=2.0, memory="2GB")
```

For example, replace `ResourceManager(scope="machine")` with the configuration
above and replace `manager.capacity({"memory": "2GB"})` with
`manager.capacity(CapacityRequest(requirements=requirements))`. Await the capacity
call while the manager is running. Replace `manager.capacity()` with
`manager.capacity(CapacityRequest())` for general headroom, which never reports
a `max_concurrency`; see
[Workloads and capacity](../guide/capacity.md). A custom inventory store also
moves to `ResourceConfig(inventory_store=...)`.

Remove `overhead_policy="strict"` and `sampling="hybrid"` from `ResourceConfig`
calls or mappings. Strict overhead protection and hybrid sampling remain active;
neither is a selectable mode.

## Admission and reservations

Put each operation's requirements, waiting behavior and reservation options into
its request object:

```python
from resourcera import AdmissionRequest, LeaseReferenceRequest, ReservationRequest

admission = AdmissionRequest(requirements=requirements, wait=True)
reservation = ReservationRequest(
    requirements=requirements, lease_id="worker-001", wait=True, auto_renew=True
)

async with manager.admission(admission) as decision:
    await execute_workload()

lease = await manager.reserve(reservation)
reference = LeaseReferenceRequest(lease_id=lease.id)
try:
    await execute_workload()
finally:
    await manager.release(reference)
```

Replace old calls such as `manager.admission(requirements, wait=True)` and
`manager.reserve(requirements, lease_id="worker-001")` with the forms above.
Pass the same `LeaseReferenceRequest` to `reservation`, `renew`, and `release`
instead of passing a `ResourceLease` or a bare string.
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
    CapacityFeedback,
    ConcurrencyRecommendationRequest,
    FailureFeedback,
    FailureKind,
    OverloadFeedback,
    RemoteConcurrencyConfig,
    RemoteOverloadFeedback,
    RemoteOverloadStatus,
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
    controller.signal_overload(OverloadFeedback(reason="Local resource pressure"))

async with manager.remote_concurrency(
    RemoteConcurrencyConfig(key="payment-api", initial_concurrency=4, max_concurrency=32)
) as remote:
    remote.report_success(RemoteSuccessFeedback(latency_seconds=0.1))
    remote.report_overload(
        RemoteOverloadFeedback(status_code=RemoteOverloadStatus.TOO_MANY_REQUESTS, retry_after="2")
    )
    remote.report_failure(FailureFeedback(kind=FailureKind.AUTHENTICATION))
    remote.report_capacity(CapacityFeedback(capacity=8))
```

Local overload and remote feedback methods require one feedback object per
call. Use `OverloadFeedback()` or `RemoteOverloadFeedback()` for default
overload feedback; use `CapacityFeedback(capacity=None)` to clear a remote
ceiling. Use the enums for typed remote status and reason values; validated
JSON represents them as their number or string values.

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
