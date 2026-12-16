# Configuration

`ResourceConfig` is the sole source of manager configuration; constructor keyword
overrides are not accepted. Passing it is optional: `ResourceManager()` is
equivalent to `ResourceManager(ResourceConfig())` and uses the defaults listed
below and in the [API reference](../api/index.md) (machine scope, 2-second
CPU/memory and 10-second disk/network sampling, 5-minute inventory, a 10% safety
margin, at most 64 concurrent admissions and 128 waiters). Pass a
`ResourceConfig` to change any setting. RESOURCERA does not read its own
environment variables; applications may parse their environment and pass
validated settings. Anything other than a `ResourceConfig` or `None` raises
`TypeError`.

```python
from resourcera import ResourceConfig, ResourceManager

config = ResourceConfig(
    cpu_memory_interval_seconds=2,
    disk_network_interval_seconds=10,
    inventory_interval_seconds=300,
    safety_margin=0.1,
    max_concurrency=8,
    max_waiters=32,
)
manager = ResourceManager(config)
```

The default attributable CPU budget is 1% of one logical CPU over 60 seconds;
estimated retained telemetry state is limited to 16 MiB. Bootstrap work has a
separately reported bounded allowance. These are control targets for attributable
work, not an operating-system CPU or memory quota.

## Interval and window minimums

Intervals and windows must be finite numbers at or above these minimums; zero,
negative, NaN, infinite and smaller values fail validation when `ResourceConfig`
is constructed, before any sampling starts. Values are not clamped.

| Setting | Default | Minimum | Rationale |
| --- | --- | --- | --- |
| `cpu_memory_interval_seconds` | 2 | 0.05 | Utilization deltas need several OS timer ticks (about 10–16 ms). |
| `disk_network_interval_seconds` | 10 | 0.05 | Same counter-delta resolution limit as CPU sampling. |
| `inventory_interval_seconds` | 300 | 1 | Inventory is a slow, comparatively expensive probe. |
| `cpu_budget_window_seconds` | 60 | 1 | The window is tracked in 60 buckets, so each bucket is at least 1/60 s. |
| `concurrency_adjustment_interval_seconds` | 2 | 0.01 | Bounds controller re-evaluation to 100 per second. |

Very short intervals are valid but spend more of the attributable CPU budget;
the strict overhead policy then slows sampling. Other durations, such as
`provider_timeout_seconds` and remote controller windows, must be finite and
positive.

Provider and inventory subprocesses have independent transient output limits:
`provider_stdout_limit_bytes` defaults to 1 MiB (maximum 16 MiB), and
`provider_stderr_limit_bytes` defaults to 64 KiB (maximum 1 MiB). Both accept
positive integer byte counts. A worker exceeding either limit fails explicitly.
These limits do not use `managed_state_budget_bytes`, which accounts for
retained monitoring state rather than subprocess output.

Set `coordination_database` to an **absolute local file path** to enable
cooperating-process SQLite leases. `sqlite_busy_timeout_seconds` (default 5)
sets how long SQLite's busy handler retries a lock before the operation fails.
Set it to `0` to fail without waiting. This is not an admission wait deadline:
a transaction already waiting on SQLite may continue past the admission deadline
before its outcome is known. Disk read/write and combined network capacity must
be configured explicitly before those throughput requirements can be admitted.

Adaptive concurrency controllers re-evaluate capacity every
`concurrency_adjustment_interval_seconds` (default 2). Each increase adds
`concurrency_increase_step` (default 1), and each controller keeps at most
`concurrency_history_size` adjustments (default 32). See
[Adaptive concurrency](../guide/concurrency.md).

`admission_wait_timeout_seconds` defaults to 5 seconds and
`concurrency_wait_timeout_seconds` defaults to `None` (no permit deadline).
Either can be configured as `None` for indefinite waits. Queue sizes are still
bounded. `admission_max_bypass` (default 8) limits how many later,
higher-priority requests can be inserted ahead of a queued request.
`admission_heartbeat_interval_seconds` (default 2, range 0.05–3600, `None` to
disable) sets how often queued admission requests record a liveness heartbeat;
heartbeats never admit a request or change its deadline. See
[Admission](../guide/admission.md) for per-call overrides, fairness and heartbeats.

Count fields (`max_provider_concurrency`, `max_concurrency`, `max_waiters`,
`admission_max_bypass`, `concurrency_increase_step`, `concurrency_history_size`)
must be real integers. Booleans, floats such as `2.0` and numeric strings such as
`"8"` are rejected rather than coerced. The same applies to the concurrency
bounds and `max_waiters` passed to `recommend_concurrency()`,
`adaptive_concurrency()` and `remote_concurrency()`, which raise `TypeError`.
Numeric intervals, budgets and margins accept numbers, not booleans or numeric
strings; `sample_process_connections` accepts only a boolean.
Scope names, provider paths, workload labels, and Retry-After values require
strings; byte strings are not decoded implicitly. Memory requirements accept
integer byte counts or human-readable size strings.

See the [API reference](../api/index.md) and
[coordination guide](../guide/coordination.md).

Configuration and operation inputs have frozen attributes. Updating them with
`model_copy(update=...)` validates the new values. The optional `inventory_store`
is a caller-owned runtime object: it is excluded from JSON serialization and
JSON schema, and even a deep model copy retains the same store. Restore it
explicitly after deserializing configuration when needed.
