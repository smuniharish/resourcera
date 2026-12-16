import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError
from refresh_engine import InMemoryStateStore

from resourcera import (
    AdaptiveConcurrencyRequest,
    AdmissionRequest,
    CapacityFeedback,
    CapacityRequest,
    ConcurrencyController,
    ConcurrencyRecommendationRequest,
    FailureFeedback,
    FailureKind,
    LeaseReferenceRequest,
    ManagerStateError,
    OverloadFeedback,
    RemoteConcurrencyConfig,
    RemoteOverloadFeedback,
    RemoteOverloadReason,
    RemoteOverloadStatus,
    RemoteSuccessFeedback,
    ReservationRequest,
    ResourceManager,
    SyncCall,
)
from resourcera.config import ResourceConfig
from resourcera.models import Metric, MetricStatus, Scope, WorkloadRequirements


def test_metric_distinguishes_zero_unknown_and_staleness() -> None:
    zero = Metric[int](
        value=0,
        unit="bytes",
        source="test",
        scope=Scope.PROCESS,
        sampled_at=datetime.now(UTC),
        sampled_monotonic=10,
        fresh_for_seconds=5,
        measurement_status=MetricStatus.AVAILABLE,
    )
    unknown = zero.model_copy(
        update={"value": None, "measurement_status": MetricStatus.UNAVAILABLE}
    )
    assert zero.status_at(15) is MetricStatus.AVAILABLE
    assert zero.status_at(15.01) is MetricStatus.STALE
    assert unknown.status_at(100) is MetricStatus.UNAVAILABLE
    assert unknown.value is None


@pytest.mark.parametrize(
    ("value", "status"),
    [(None, MetricStatus.AVAILABLE), (0, MetricStatus.UNAVAILABLE)],
)
def test_metric_rejects_contradictory_status(value: int | None, status: MetricStatus) -> None:
    with pytest.raises(ValidationError):
        Metric[int](
            value=value,
            unit="bytes",
            source="test",
            scope=Scope.PROCESS,
            sampled_at=datetime.now(UTC),
            sampled_monotonic=10,
            fresh_for_seconds=5,
            measurement_status=status,
        )


def test_workload_byte_units_and_invalid_demands() -> None:
    request = WorkloadRequirements.model_validate({"cpu": 2.0, "memory": "2GB"})
    assert request.cpu == 2.0
    assert request.memory == 2_000_000_000
    assert WorkloadRequirements.model_validate({"memory": "2GiB"}).memory == 2 * 1024**3
    for data in ({}, {"cpu": 0}, {"memory": "0B"}, {"cpu": float("inf")}):
        with pytest.raises(ValidationError):
            WorkloadRequirements.model_validate(data)


def test_config_rejects_unbounded_or_unknown_values() -> None:
    with pytest.raises(ValidationError):
        ResourceConfig(cpu_memory_interval_seconds=float("inf"))
    with pytest.raises(ValidationError):
        ResourceConfig.model_validate({"undeclared_setting": True})
    with pytest.raises(ValidationError, match="overhead_policy"):
        ResourceConfig.model_validate({"overhead_policy": "strict"})
    with pytest.raises(ValidationError, match="sampling"):
        ResourceConfig.model_validate({"sampling": "hybrid"})


def test_sqlite_busy_timeout_is_finite_and_configurable() -> None:
    assert ResourceConfig().sqlite_busy_timeout_seconds == 5
    assert ResourceConfig(sqlite_busy_timeout_seconds=0).sqlite_busy_timeout_seconds == 0
    for value in (-1, float("nan"), float("inf"), -float("inf"), 1e100):
        with pytest.raises(ValidationError):
            ResourceConfig.model_validate({"sqlite_busy_timeout_seconds": value})


INTERVAL_MINIMUMS = {
    "cpu_memory_interval_seconds": 0.05,
    "disk_network_interval_seconds": 0.05,
    "inventory_interval_seconds": 1.0,
    "cpu_budget_window_seconds": 1.0,
    "concurrency_adjustment_interval_seconds": 0.01,
}


@pytest.mark.parametrize("field", INTERVAL_MINIMUMS)
@pytest.mark.parametrize(
    "value",
    [0.0, -1.0, float("nan"), float("inf"), float("-inf"), 5e-324, 1e-12],
)
def test_sampling_and_window_settings_reject_invalid_values(field: str, value: float) -> None:
    with pytest.raises(ValidationError, match=field):
        ResourceConfig.model_validate({field: value})


@pytest.mark.parametrize(("field", "minimum"), INTERVAL_MINIMUMS.items())
def test_sampling_and_window_minimums_are_inclusive(field: str, minimum: float) -> None:
    with pytest.raises(ValidationError, match="greater than or equal"):
        ResourceConfig.model_validate({field: minimum * 0.999})
    assert getattr(ResourceConfig.model_validate({field: minimum}), field) == minimum
    assert getattr(ResourceConfig.model_validate({field: 1e9}), field) == 1e9


def test_remote_overload_rejects_coerced_status_codes() -> None:
    for value in (429.0, True, "429"):
        with pytest.raises(ValidationError):
            RemoteOverloadFeedback.model_validate({"status_code": value})
    feedback = RemoteOverloadFeedback.model_validate({"status_code": 429, "reason": "timeout"})
    assert feedback.status_code is RemoteOverloadStatus.TOO_MANY_REQUESTS
    assert feedback.reason is RemoteOverloadReason.TIMEOUT
    assert RemoteOverloadFeedback.model_validate_json(feedback.model_dump_json()) == feedback


def test_operation_input_round_trips() -> None:
    for request in (
        CapacityRequest(),
        CapacityRequest(requirements=WorkloadRequirements(memory="1MiB")),
        LeaseReferenceRequest(lease_id="a" * 128),
        OverloadFeedback(reason="Observed pressure."),
        FailureFeedback(kind=FailureKind.INVALID_REQUEST),
        CapacityFeedback(capacity=1),
        CapacityFeedback(capacity=None),
    ):
        assert type(request).model_validate_json(request.model_dump_json()) == request


@pytest.mark.parametrize(
    ("model", "data"),
    [
        (CapacityRequest, {"requirements": {}}),
        (CapacityRequest, {"memory": "1MiB"}),
        (LeaseReferenceRequest, {}),
        (LeaseReferenceRequest, {"lease_id": 123}),
        (LeaseReferenceRequest, {"lease_id": ""}),
        (LeaseReferenceRequest, {"lease_id": "invalid lease"}),
        (LeaseReferenceRequest, {"lease_id": "lease\n"}),
        (LeaseReferenceRequest, {"lease_id": "é"}),
        (LeaseReferenceRequest, {"lease_id": "a" * 129}),
        (OverloadFeedback, {"reason": "  "}),
        (FailureFeedback, {}),
        (FailureFeedback, {"kind": "timeout"}),
        (CapacityFeedback, {}),
        (CapacityFeedback, {"capacity": 0}),
        (CapacityFeedback, {"capacity": True}),
        (CapacityFeedback, {"capacity": "2"}),
    ],
)
def test_operation_input_validation(
    model: type[
        CapacityRequest
        | LeaseReferenceRequest
        | OverloadFeedback
        | FailureFeedback
        | CapacityFeedback
    ],
    data: dict[str, object],
) -> None:
    with pytest.raises(ValidationError):
        model.model_validate(data)


def test_reservation_rejects_coerced_lease_identifiers() -> None:
    for value in (b"worker-001", 123, True):
        with pytest.raises(ValidationError):
            ReservationRequest.model_validate(
                {"requirements": {"memory": "1MiB"}, "lease_id": value}
            )
    assert (
        ReservationRequest.model_validate(
            {"requirements": {"memory": "1MiB"}, "lease_id": "worker-001"}
        ).lease_id
        == "worker-001"
    )


@pytest.mark.parametrize(
    ("model", "data"),
    [
        (ResourceConfig, {"scope": b"machine"}),
        (ResourceConfig, {"accelerator_providers": [b"example:probe"]}),
        (WorkloadRequirements, {"accelerator_type": b"gpu"}),
        (WorkloadRequirements, {"memory": "1MiB", "profile": b"cpu-bound"}),
        (WorkloadRequirements, {"memory": b"1MiB"}),
        (WorkloadRequirements, {"accelerator_memory": bytearray(b"1MiB")}),
        (WorkloadRequirements, {"memory": 1.0}),
        (RemoteOverloadFeedback, {"retry_after": b"2"}),
    ],
)
def test_inputs_reject_coerced_text_and_byte_counts(model, data: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        model.model_validate(data)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("cpu_memory_interval_seconds", True),
        ("admission_wait_timeout_seconds", "2"),
        ("managed_state_budget_bytes", True),
        ("managed_state_budget_bytes", 1024.0),
        ("sample_process_connections", "yes"),
        ("lease_duration_seconds", True),
    ],
)
def test_config_rejects_coerced_numeric_and_boolean_inputs(field: str, value: object) -> None:
    with pytest.raises(ValidationError):
        ResourceConfig.model_validate({field: value})


@pytest.mark.parametrize(
    ("model", "field"),
    [
        (AdmissionRequest, "wait_timeout_seconds"),
        (ReservationRequest, "wait_timeout_seconds"),
        (AdaptiveConcurrencyRequest, "permit_timeout_seconds"),
        (AdaptiveConcurrencyRequest, "admission_timeout_seconds"),
    ],
)
def test_request_timeout_round_trip_preserves_omitted_and_none(model, field: str) -> None:
    data = {"requirements": {"memory": "1MiB"}}
    omitted = model.model_validate(data)
    indefinite = model.model_validate({**data, field: None})
    assert field not in json.loads(omitted.model_dump_json())
    assert json.loads(indefinite.model_dump_json())[field] is None
    assert model.model_validate_json(omitted.model_dump_json()) == omitted
    assert model.model_validate_json(indefinite.model_dump_json()) == indefinite
    update = (
        {"wait": True} if model in (AdmissionRequest, ReservationRequest) else {"max_waiters": 2}
    )
    assert field not in omitted.model_copy(update=update).model_dump()
    for invalid in (0, -1, True, float("inf"), "1"):
        with pytest.raises(ValidationError):
            model.model_validate({**data, field: invalid})


def test_input_copy_validates_updates_and_preserves_store_identity() -> None:
    store = InMemoryStateStore()
    config = ResourceConfig(inventory_store=store)
    assert config.model_copy(deep=True).inventory_store is store
    assert "inventory_store" not in config.model_dump()
    assert "inventory_store" not in ResourceConfig.model_json_schema()["properties"]
    request = AdmissionRequest(requirements=WorkloadRequirements(memory="1MiB"))
    for model, update in (
        (config, {"max_waiters": 0}),
        (request, {"wait_timeout_seconds": -1}),
        (request.requirements, {"cpu": float("inf")}),
        (RemoteConcurrencyConfig(key="api"), {"max_concurrency": 0}),
    ):
        with pytest.raises(ValidationError):
            model.model_copy(update=update)


@pytest.mark.parametrize(
    ("model", "data"),
    [
        (ResourceConfig, {"scope": "machine", "max_concurrency": 8}),
        (
            ConcurrencyRecommendationRequest,
            {"requirements": {"memory": "1MiB"}, "max_concurrency": 4},
        ),
        (RemoteConcurrencyConfig, {"key": "api", "initial_concurrency": 2}),
        (RemoteSuccessFeedback, {"latency_seconds": 0.1, "remote_queue_wait_seconds": 0.01}),
        (RemoteOverloadFeedback, {"status_code": 429, "retry_after": "3"}),
    ],
)
def test_focused_input_json_round_trip(model, data: dict[str, object]) -> None:
    value = model.model_validate(data)
    assert model.model_validate_json(value.model_dump_json()) == value
    assert value.model_copy(deep=True) == value
    with pytest.raises(ValidationError):
        setattr(value, next(iter(data)), None)


def test_executor_call_requires_immutable_argument_tuple() -> None:
    with ThreadPoolExecutor(max_workers=1) as executor:
        call = SyncCall(executor=executor, function=str, args=(1,))
        with pytest.raises(FrozenInstanceError):
            call.args = ()  # type: ignore[misc]
        with pytest.raises(TypeError, match="args must be a tuple"):
            SyncCall(executor=executor, function=str, args=1)  # type: ignore[arg-type]


@pytest.mark.anyio
async def test_operations_reject_another_operation_request() -> None:
    manager = ResourceManager()
    requirements = WorkloadRequirements(memory="1MiB")
    reservation = ReservationRequest(requirements=requirements, lease_id="lease")
    adaptive = AdaptiveConcurrencyRequest(requirements=requirements, max_waiters=2)
    with pytest.raises(TypeError, match="AdmissionRequest"):
        manager.admission(reservation)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="ConcurrencyRecommendationRequest"):
        await manager.recommend_concurrency(adaptive)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="AdaptiveConcurrencyRequest"):
        manager.adaptive_concurrency(
            ConcurrencyRecommendationRequest(requirements=requirements)  # type: ignore[arg-type]
        )


def test_manager_and_controller_configuration_cannot_be_replaced() -> None:
    config = ResourceConfig(max_concurrency=8)
    manager = ResourceManager(config)
    assert manager.config is config
    with pytest.raises(AttributeError):
        manager.config = ResourceConfig()  # type: ignore[misc]
    controller = ConcurrencyController(
        manager, AdaptiveConcurrencyRequest(requirements=WorkloadRequirements(memory="1MiB"))
    )
    with pytest.raises(AttributeError):
        controller.requirements = WorkloadRequirements(cpu=1)  # type: ignore[misc]
    remote = manager.remote_concurrency(RemoteConcurrencyConfig(key="api"))
    with pytest.raises(AttributeError):
        remote.key = "different-api"  # type: ignore[misc]


@pytest.mark.anyio
async def test_closed_manager_rejects_new_controllers() -> None:
    manager = ResourceManager()
    await manager.close()
    with pytest.raises(ManagerStateError):
        manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(requirements=WorkloadRequirements(memory="1MiB"))
        )
    with pytest.raises(ManagerStateError):
        manager.remote_concurrency(RemoteConcurrencyConfig(key="api"))


@pytest.mark.anyio
async def test_direct_local_controller_is_owned_by_manager() -> None:
    manager = ResourceManager()
    request = AdaptiveConcurrencyRequest(requirements=WorkloadRequirements(memory="1MiB"))
    controller = ConcurrencyController(manager, request)
    await manager.close()
    assert controller.state.closed
    with pytest.raises(ManagerStateError):
        ConcurrencyController(manager, request)
