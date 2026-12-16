# Workloads, capacity, and coordination

Specify at least one measured demand using `WorkloadRequirements`.
CPU is expressed in CPU equivalents; memory accepts values such as `"1GiB"`;
disk and network demands are bytes per second. Accelerator memory is per device.
Profile names label workloads but do not infer demands.

`await manager.capacity(CapacityRequest(requirements=requirements))` provides `max_concurrency`,
`limiting_resource`, and assumptions. `max_concurrency=None` means capacity is
unknown; zero means known capacity is exhausted. Disk and network capacity
estimates require explicit throughput ceilings in `ResourceConfig`.

`manager.admission(AdmissionRequest(requirements=requirements))` is an async context manager. Rejection raises
`AdmissionRejectedError` with a decision. Waiting is off by default; `wait=True`
uses a finite timeout and bounded queue. Keep the context open until work finishes;
lease loss cancels protected work and surfaces `ReservationError`.

`await manager.recommend_concurrency(ConcurrencyRecommendationRequest(requirements=requirements, ...))`
returns a bounded `recommended_limit` with its limiting resource, reason, and
confidence. Use it to size a `ThreadPoolExecutor`; there is no separate worker API.
`manager.adaptive_concurrency(AdaptiveConcurrencyRequest(requirements=requirements, ...))` returns a
controller. Enter it as an async context to start periodic adjustment and ensure cleanup.
Its `slot()` holds a permit and a lease, and its
`run_sync(SyncCall(executor=executor, function=fn, args=args))` releases capacity
only after the callable finishes.
Limits drop immediately, rise slowly, hold while capacity is unknown, and never
cancel admitted work. `signal_overload(OverloadFeedback())` halves the limit after local resource
overload. Use a separate remote controller for HTTP 429 and remote timeouts.
Send remote feedback as `RemoteSuccessFeedback`, `RemoteOverloadFeedback`,
`FailureFeedback`, or `CapacityFeedback`, as appropriate. Inspect `controller.state` for the limit,
counts, reason, and bounded history.

`reserve` creates a standalone lease. Pass `LeaseReferenceRequest(lease_id=lease.id)`
to `renew`, `reservation`, and `release`.
Default claims coordinate only the current interpreter. An explicit shared SQLite
database coordinates cooperating processes on the same machine and local
filesystem; it is not distributed coordination, authentication, or OS isolation.
Never assume nonparticipants honor a reservation.
