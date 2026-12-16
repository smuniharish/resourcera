"""Typed resource measurements, requirements, and decisions."""

from __future__ import annotations

import time
from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import Literal, Self

from pydantic import (
    BaseModel,
    ByteSize,
    ConfigDict,
    Field,
    computed_field,
    field_validator,
    model_validator,
)


class Scope(StrEnum):
    """Visibility or coordination boundary."""

    PROCESS = "process"
    MACHINE = "machine"
    DISTRIBUTED = "distributed"


class MetricStatus(StrEnum):
    """Availability and quality of a measurement."""

    AVAILABLE = "available"
    UNAVAILABLE = "unavailable"
    UNSUPPORTED = "unsupported"
    STALE = "stale"
    ESTIMATED = "estimated"
    ERROR = "error"


class DeviceStatus(StrEnum):
    """Device and provider capability states."""

    DEVICE_NOT_DETECTED = "device_not_detected"
    DEVICE_DETECTED = "device_detected"
    PROVIDER_NOT_INSTALLED = "provider_not_installed"
    PROVIDER_AVAILABLE = "provider_available"
    DEVICE_INACCESSIBLE = "device_inaccessible"
    TELEMETRY_AVAILABLE = "telemetry_available"
    PARTIAL_TELEMETRY = "partial_telemetry"
    PROVIDER_ERROR = "provider_error"
    DEVICE_UNSUPPORTED = "device_unsupported"


class LimitState(StrEnum):
    """Whether an OS limit is known, absent, or unknown."""

    FINITE = "finite"
    UNLIMITED = "unlimited"
    UNKNOWN = "unknown"
    NOT_APPLICABLE = "not_applicable"


class AdmissionReasonCode(StrEnum):
    """Stable machine-readable explanation for an admission decision."""

    ADMITTED = "admitted"
    UNSPECIFIED = "unspecified"
    CAPACITY_UNKNOWN = "capacity_unknown"
    RESOURCE_CAPACITY = "resource_capacity"
    CPU_CAPACITY = "cpu_capacity"
    MEMORY_CAPACITY = "memory_capacity"
    DISK_READ_CAPACITY = "disk_read_capacity"
    DISK_WRITE_CAPACITY = "disk_write_capacity"
    NETWORK_CAPACITY = "network_capacity"
    ACCELERATOR_CAPACITY = "accelerator_capacity"
    CONCURRENCY_LIMIT = "concurrency_limit"
    OVERHEAD_POLICY = "overhead_policy"
    QUEUE_FULL = "queue_full"
    QUEUE_PRIORITY = "queue_priority"
    WAIT_TIMEOUT = "wait_timeout"
    IMPOSSIBLE_MEMORY = "impossible_memory"


class FrozenModel(BaseModel):
    """Base for public records with immutable attributes."""

    model_config = ConfigDict(frozen=True, extra="forbid", allow_inf_nan=False)


class _InputModel(FrozenModel):
    """Keep copied user inputs subject to the same validation as new inputs."""

    def model_copy(self, *, update: Mapping[str, object] | None = None, deep: bool = False) -> Self:
        copied = super().model_copy(deep=deep)
        if not update:
            return copied
        values = {name: getattr(copied, name) for name in copied.model_fields_set}
        values.update(update)
        return type(self).model_validate(values)


class Metric[T](FrozenModel):
    """A value with explicit units, origin, freshness, and quality."""

    value: T | None
    unit: str
    source: str
    scope: Scope
    sampled_at: datetime
    sampled_monotonic: float = Field(ge=0)
    fresh_for_seconds: float = Field(gt=0)
    measurement_status: MetricStatus
    detail: str | None = None
    confidence: float | None = Field(default=None, ge=0, le=1)

    @model_validator(mode="after")
    def validate_measurement(self) -> Metric[T]:
        """Reject contradictory value and status combinations."""
        has_value = self.measurement_status in {
            MetricStatus.AVAILABLE,
            MetricStatus.ESTIMATED,
            MetricStatus.STALE,
        }
        if has_value != (self.value is not None):
            raise ValueError("metric value must match its measurement status")
        if self.sampled_at.utcoffset() is None:
            raise ValueError("sampled_at must be timezone-aware")
        return self

    def status_at(self, monotonic_time: float) -> MetricStatus:
        """Return the status at a supplied monotonic time."""
        if (
            self.measurement_status in {MetricStatus.AVAILABLE, MetricStatus.ESTIMATED}
            and monotonic_time - self.sampled_monotonic > self.fresh_for_seconds
        ):
            return MetricStatus.STALE
        return self.measurement_status

    @computed_field
    @property
    def status(self) -> MetricStatus:
        """Current status, including expiration without a new sample."""
        return self.status_at(time.monotonic())

    @computed_field
    @property
    def age_seconds(self) -> float:
        """Age of this observation on the current monotonic clock."""
        return max(0.0, time.monotonic() - self.sampled_monotonic)


class CpuMetrics(FrozenModel):
    """CPU capacity, utilization, and process measurements."""

    logical_cores: Metric[int]
    physical_cores: Metric[int]
    utilization_percent: Metric[float]
    per_core_utilization_percent: Metric[tuple[float, ...]]
    process_utilization_percent: Metric[float]
    affinity_cpus: Metric[tuple[int, ...]]
    quota_cores: Metric[float]
    quota_state: LimitState
    cgroup_utilization_cores: Metric[float]
    cgroup_headroom_cores: Metric[float]
    throttled_seconds: Metric[float]
    throttled_seconds_per_second: Metric[float]
    frequency_mhz: Metric[float]
    load_average_1m: Metric[float]
    runnable_tasks: Metric[int]
    process_threads: Metric[int]


class MemoryMetrics(FrozenModel):
    """Host, process, and cgroup memory measurements in bytes."""

    total_bytes: Metric[int]
    available_bytes: Metric[int]
    used_bytes: Metric[int]
    process_rss_bytes: Metric[int]
    process_vms_bytes: Metric[int]
    process_uss_bytes: Metric[int]
    swap_total_bytes: Metric[int]
    swap_used_bytes: Metric[int]
    cgroup_limit_bytes: Metric[int]
    cgroup_limit_state: LimitState
    cgroup_usage_bytes: Metric[int]
    cgroup_available_bytes: Metric[int]


class FilesystemMetrics(FrozenModel):
    """Capacity of an accessible mounted filesystem."""

    device: str
    mountpoint: str
    total_bytes: Metric[int]
    free_bytes: Metric[int]


class DiskMetrics(FrozenModel):
    """Disk rates and filesystem capacity."""

    filesystems: tuple[FilesystemMetrics, ...]
    read_bytes_per_second: Metric[float]
    write_bytes_per_second: Metric[float]
    read_operations_per_second: Metric[float]
    write_operations_per_second: Metric[float]
    queue_depth: Metric[float]
    latency_ms: Metric[float]


class NetworkInterfaceMetrics(FrozenModel):
    """A network interface's observed rates and link speed."""

    name: str
    link_speed_bps: Metric[float]
    sent_bytes_per_second: Metric[float]
    received_bytes_per_second: Metric[float]
    sent_packets_per_second: Metric[float]
    received_packets_per_second: Metric[float]
    errors: Metric[int]
    drops: Metric[int]


class PressureMetrics(FrozenModel):
    """Pressure stall indicators where the OS exposes them."""

    cpu_percent: Metric[float]
    memory_percent: Metric[float]
    io_percent: Metric[float]


class AcceleratorDevice(FrozenModel):
    """An OS-visible accelerator and its independently available telemetry."""

    id: str
    vendor: str | None
    kind: str
    model: str | None = None
    uuid: str | None = None
    driver_version: str | None = None
    statuses: tuple[DeviceStatus, ...]
    source: str
    memory_total_bytes: Metric[int]
    memory_used_bytes: Metric[int]
    utilization_percent: Metric[float]
    process_memory_bytes: Metric[int]
    detail: str | None = None


class ProviderInfo(FrozenModel):
    """Provider health and supported capabilities."""

    name: str
    statuses: tuple[DeviceStatus, ...]
    supported_vendors: tuple[str, ...] = ()
    supported_device_types: tuple[str, ...] = ()
    supported_operating_systems: tuple[str, ...] = ()
    required_dependencies: tuple[str, ...] = ()
    supported_metrics: tuple[str, ...] = ()
    discovery_supported: bool = True
    sampling_supported: bool = False
    limitations: tuple[str, ...] = ()
    detail: str | None = None


class OverheadMetrics(FrozenModel):
    """Attributable monitoring work and explicitly limited state."""

    cpu_seconds: Metric[float]
    bootstrap_cpu_seconds: Metric[float]
    cpu_budget_seconds: float = Field(gt=0)
    managed_state_bytes: Metric[int]
    owned_tasks: Metric[int]
    owned_threads: Metric[int]
    sampling_duration_seconds: Metric[float]
    provider_cpu_seconds: Metric[float]
    provider_duration_seconds: Metric[float]
    accelerator_poll_cpu_seconds: Metric[float]
    disk_activity_bytes: Metric[int]
    network_activity_bytes: Metric[int]
    state: str
    degraded: bool


class ResourceSnapshot(FrozenModel):
    """A normalized, cached observation of visible resources.

    ``container_id`` is set only when the Linux cgroup path names a recognized
    container runtime ID; otherwise it is ``None``. ``cgroup_path`` is the
    process's cgroup path as reported by ``/proc/self/cgroup`` (relative to its
    cgroup namespace) and is not itself a container identity.
    """

    id: str
    timestamp: datetime
    scope: Scope
    host_id: str | None
    process_id: int | None
    container_id: str | None
    cgroup_path: str | None
    cpu: CpuMetrics
    memory: MemoryMetrics
    disk: DiskMetrics
    network: tuple[NetworkInterfaceMetrics, ...]
    network_connections: Metric[int]
    accelerators: tuple[AcceleratorDevice, ...]
    pressure: PressureMetrics
    providers: tuple[ProviderInfo, ...]
    overhead: OverheadMetrics
    sampling_duration_seconds: float = Field(ge=0)


class WorkloadProfile(StrEnum):
    """Names for workload classes; demands must still be supplied explicitly."""

    CPU_BOUND = "cpu-bound"
    MEMORY_BOUND = "memory-bound"
    IO_BOUND = "io-bound"
    NETWORK_BOUND = "network-bound"
    DISK_BOUND = "disk-bound"
    GPU_BOUND = "gpu-bound"
    MIXED = "mixed"


class WorkloadRequirements(_InputModel):
    """Per-workload resource requirements; accelerator memory is per device."""

    cpu: float | None = Field(default=None, gt=0, strict=True)
    memory: ByteSize | None = None
    disk_read_bytes_per_second: float | None = Field(default=None, gt=0, strict=True)
    disk_write_bytes_per_second: float | None = Field(default=None, gt=0, strict=True)
    network_bytes_per_second: float | None = Field(default=None, gt=0, strict=True)
    accelerator_type: str | None = None
    accelerator_memory: ByteSize | None = None
    accelerator_count: int | None = Field(default=None, gt=0, strict=True)
    priority: int = Field(default=0, strict=True)
    safety_margin: float | None = Field(default=None, ge=0, lt=1, strict=True)
    profile: WorkloadProfile | str | None = None

    @field_validator("memory", "accelerator_memory", mode="before")
    @classmethod
    def validate_byte_count_type(cls, value: object) -> object:
        """Accept integer byte counts or human-readable size strings."""
        if value is not None and (isinstance(value, bool) or not isinstance(value, (int, str))):
            raise ValueError("byte counts must be integers or size strings")
        return value

    @field_validator("accelerator_type", "profile", mode="before")
    @classmethod
    def validate_label(cls, value: object) -> object:
        """Require non-blank string labels."""
        if value is not None:
            if not isinstance(value, str):
                raise ValueError("labels must be strings")
            if not value.strip():
                raise ValueError("labels must not be blank")
        return value

    @model_validator(mode="after")
    def require_demand(self) -> WorkloadRequirements:
        """Require a measurable resource demand."""
        if self.memory is not None and self.memory <= 0:
            raise ValueError("memory must be positive")
        if self.accelerator_memory is not None and self.accelerator_memory <= 0:
            raise ValueError("accelerator memory must be positive")
        if all(
            value is None
            for value in (
                self.cpu,
                self.memory,
                self.disk_read_bytes_per_second,
                self.disk_write_bytes_per_second,
                self.network_bytes_per_second,
                self.accelerator_type,
                self.accelerator_memory,
                self.accelerator_count,
            )
        ):
            raise ValueError("at least one resource requirement is required")
        return self


class ResourceAvailability(FrozenModel):
    """An available amount and the reason it can or cannot be estimated."""

    value: float | None = Field(ge=0)
    unit: str
    status: MetricStatus
    reason: str
    sources: tuple[str, ...] = ()
    confidence: float | None = Field(default=None, ge=0, le=1)

    @model_validator(mode="after")
    def validate_availability(self) -> ResourceAvailability:
        """Do not represent unknown capacity as a numeric amount."""
        has_value = self.status in {MetricStatus.AVAILABLE, MetricStatus.ESTIMATED}
        if has_value != (self.value is not None):
            raise ValueError("availability value must match its status")
        return self


class CapacityResult(FrozenModel):
    """An explainable capacity estimate, not a reservation or guarantee."""

    available: dict[str, ResourceAvailability]
    max_concurrency: int | None = Field(ge=0)
    limiting_resource: str | None
    assumptions: tuple[str, ...]
    snapshot_id: str
    snapshot_age_seconds: float = Field(ge=0)
    safety_margin: float = Field(ge=0, lt=1)
    accelerator_devices: tuple[str, ...] = ()


class AdmissionDecision(FrozenModel):
    """An admission outcome and its supporting capacity estimate."""

    accepted: bool
    requirements: WorkloadRequirements
    capacity: CapacityResult
    policy: str
    reason: str
    reason_code: AdmissionReasonCode = Field(
        default_factory=lambda data: (
            AdmissionReasonCode.ADMITTED
            if data.get("accepted") is True
            else AdmissionReasonCode.UNSPECIFIED
        )
    )
    lease_id: str | None = None


class AdmissionWaiterState(FrozenModel):
    """One request currently queued for admission; terminal waiters are not retained.

    Durations are monotonic seconds. ``status`` is ``"heartbeat_overdue"`` when the
    waiter's last heartbeat (or its enqueue time, before the first heartbeat) is older
    than two heartbeat intervals. The request is still queued and waiting: an overdue
    heartbeat indicates a delayed or congested event loop, not a failed waiter, and never
    removes, admits or times out the request. Heartbeat fields are zero or ``None`` when
    heartbeats are disabled or have not happened yet.
    """

    sequence: int = Field(ge=1)
    lease_id: str
    priority: int
    position: int = Field(ge=0)
    status: Literal["waiting", "heartbeat_overdue"]
    wait_seconds: float = Field(ge=0)
    timeout_seconds: float | None = Field(default=None, gt=0)
    remaining_seconds: float | None = Field(default=None, ge=0)
    heartbeat_count: int = Field(ge=0)
    last_heartbeat_age_seconds: float | None = Field(default=None, ge=0)
    missed_heartbeat_count: int = Field(ge=0)
    max_heartbeat_delay_seconds: float | None = Field(default=None, ge=0)


class AdmissionState(FrozenModel):
    """Local admission queue, waiter liveness and owned reservation counters.

    Waiter heartbeats report liveness only: they never imply that resources are
    available and never extend a deadline. ``timeout_seconds``/``remaining_seconds`` of
    ``None`` mean an indefinite wait. Counters are cumulative for this manager;
    ``last_heartbeat_at`` is UTC wall-clock time derived from the monotonic clock.
    """

    queue_capacity: int = Field(ge=1)
    queue_depth: int = Field(ge=0)
    available_queue_slots: int = Field(ge=0)
    oldest_wait_seconds: float | None = Field(default=None, ge=0)
    priority_distribution: tuple[tuple[int, int], ...] = ()
    active_reservations: int = Field(ge=0)
    rejected_count: int = Field(ge=0)
    timeout_count: int = Field(ge=0)
    cancelled_waiter_count: int = Field(ge=0)
    completed_wait_count: int = Field(ge=0)
    total_wait_seconds: float = Field(ge=0)
    admitted_waiter_count: int = Field(default=0, ge=0)
    shutdown_waiter_count: int = Field(default=0, ge=0)
    indefinite_waiter_count: int = Field(default=0, ge=0)
    finite_waiter_count: int = Field(default=0, ge=0)
    heartbeat_interval_seconds: float | None = Field(default=None, gt=0)
    heartbeat_count: int = Field(default=0, ge=0)
    missed_heartbeat_count: int = Field(default=0, ge=0)
    max_heartbeat_delay_seconds: float | None = Field(default=None, ge=0)
    last_heartbeat_at: datetime | None = None
    heartbeat_overdue_waiter_count: int = Field(default=0, ge=0)
    waiters: tuple[AdmissionWaiterState, ...] = ()


class ResourceLease(FrozenModel):
    """A logical reservation owned by one resource manager."""

    id: str
    owner_id: str
    scope: Scope
    expires_at: datetime
    expires_monotonic: float = Field(ge=0)
    requirements: WorkloadRequirements
    accelerator_devices: tuple[str, ...] = ()
    accelerator_uuids: tuple[str, ...] = ()
    decision: AdmissionDecision

    @model_validator(mode="after")
    def validate_lease(self) -> ResourceLease:
        """Ensure the lease agrees with its accepted admission decision."""
        if self.expires_at.utcoffset() is None:
            raise ValueError("expires_at must be timezone-aware")
        if (
            not self.decision.accepted
            or self.decision.lease_id != self.id
            or self.decision.requirements != self.requirements
            or len(set(self.accelerator_devices)) != len(self.accelerator_devices)
            or len(set(self.accelerator_uuids)) != len(self.accelerator_uuids)
        ):
            raise ValueError("lease and admission decision are inconsistent")
        return self


class ConcurrencyRecommendation(FrozenModel):
    """A bounded concurrency limit derived from one capacity estimate; not a guarantee."""

    recommended_limit: int = Field(ge=1)
    min_concurrency: int = Field(ge=1)
    max_concurrency: int = Field(ge=1)
    estimated_limit: int | None = Field(ge=0)
    capacity_known: bool
    limiting_resource: str | None
    capacity: CapacityResult
    snapshot_id: str
    snapshot_age_seconds: float = Field(ge=0)
    safety_margin: float = Field(ge=0, lt=1)
    assumptions: tuple[str, ...]
    reason: str
    confidence: float = Field(ge=0, le=1)

    @model_validator(mode="after")
    def validate_bounds(self) -> ConcurrencyRecommendation:
        """Keep the recommendation inside the developer-defined bounds."""
        if not self.min_concurrency <= self.recommended_limit <= self.max_concurrency:
            raise ValueError("recommended_limit must lie within the configured bounds")
        return self


class ConcurrencyAdjustment(FrozenModel):
    """One change to an adaptive controller's concurrency limit."""

    at: datetime
    previous_limit: int = Field(ge=1)
    new_limit: int = Field(ge=1)
    recommended_limit: int = Field(ge=1)
    limiting_resource: str | None
    reason: str


class ConcurrencyState(FrozenModel):
    """A point-in-time view of an adaptive concurrency controller."""

    current_limit: int = Field(ge=1)
    recommended_limit: int = Field(ge=1)
    min_concurrency: int = Field(ge=1)
    max_concurrency: int = Field(ge=1)
    active_count: int = Field(ge=0)
    pending_count: int = Field(ge=0)
    admission_waiter_count: int = Field(default=0, ge=0)
    total_pending_count: int = Field(default=0, ge=0)
    permit_queue_capacity: int = Field(default=1, ge=1)
    available_permit_queue_slots: int = Field(default=0, ge=0)
    oldest_permit_wait_seconds: float | None = Field(default=None, ge=0)
    oldest_admission_wait_seconds: float | None = Field(default=None, ge=0)
    rejected_count: int = Field(default=0, ge=0)
    timeout_count: int = Field(default=0, ge=0)
    cancelled_waiter_count: int = Field(default=0, ge=0)
    available_permits: int = Field(ge=0)
    last_evaluated_at: datetime | None
    last_adjusted_at: datetime | None
    limiting_resource: str | None
    adjustment_reason: str
    capacity: CapacityResult | None
    confidence: float = Field(ge=0, le=1)
    snapshot_age_seconds: float | None = Field(ge=0)
    pressure_percent: dict[str, float | None]
    closed: bool
    history: tuple[ConcurrencyAdjustment, ...]
