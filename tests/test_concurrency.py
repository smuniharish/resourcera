import asyncio
import math
import multiprocessing
import os
import threading
import time
from collections.abc import Awaitable, Callable
from concurrent.futures import Executor, Future, ProcessPoolExecutor, ThreadPoolExecutor

import anyio
import anyio.lowlevel
import pytest

import resourcera.concurrency as concurrency_module
from resourcera import (
    AdaptiveConcurrencyRequest,
    AdmissionRejectedError,
    CapacityRequest,
    ConcurrencyController,
    ConcurrencyRecommendationRequest,
    ConcurrencyState,
    LeaseReferenceRequest,
    ManagerStateError,
    OverloadFeedback,
    ReservationError,
    ReservationRequest,
    ResourceConfig,
    ResourceManager,
    SyncCall,
    WorkloadProfile,
    WorkloadRequirements,
)
from resourcera.metrics import SampleClock, metric
from resourcera.models import ResourceSnapshot, Scope

GB = 1_000_000_000
MEMORY: dict[str, object] = {"memory": GB, "safety_margin": 0}


@pytest.fixture(params=["asyncio", "trio"])
def anyio_backend(request: pytest.FixtureRequest) -> str:
    return request.param


def settings(**values: object) -> ResourceConfig:
    return ResourceConfig.model_validate(
        {
            "cpu_memory_interval_seconds": 60,
            "disk_network_interval_seconds": 60,
            "cpu_budget_fraction": 1,
            "concurrency_adjustment_interval_seconds": 60,
            "admission_wait_timeout_seconds": 0.5,
            **values,
        }
    )


_INJECTED: dict[int, ResourceSnapshot] = {}


@pytest.fixture
def snapshot(snapshot: ResourceSnapshot) -> ResourceSnapshot:
    overhead = snapshot.overhead.model_copy(update={"state": "normal", "degraded": False})
    return snapshot.model_copy(update={"overhead": overhead})


async def start_manager(snapshot: ResourceSnapshot, config: ResourceConfig) -> ResourceManager:
    manager = ResourceManager(config)
    await manager.start()
    runtime = manager._runtime
    assert runtime is not None
    # Background sampling and live overhead accounting on slow CI runners must not
    # replace the injected measurements or mark them degraded mid-test.
    key = id(runtime)
    runtime._publish = lambda sample: None
    runtime.snapshot = lambda: _INJECTED[key]
    use(manager, snapshot)
    return manager


def use(manager: ResourceManager, snapshot: ResourceSnapshot) -> None:
    assert manager._runtime is not None
    _INJECTED[id(manager._runtime)] = snapshot
    manager._runtime._snapshot = snapshot


def stale_memory(snapshot: ResourceSnapshot) -> ResourceSnapshot:
    metric = snapshot.memory.cgroup_available_bytes
    old = metric.model_copy(
        update={"sampled_monotonic": time.monotonic() - metric.fresh_for_seconds - 3600}
    )
    return snapshot.model_copy(
        update={"memory": snapshot.memory.model_copy(update={"cgroup_available_bytes": old})}
    )


def measured[T](value: T, unit: str):
    return metric(value, unit, "test", Scope.MACHINE, SampleClock.now(), 60)


def with_memory(snapshot: ResourceSnapshot, available: int) -> ResourceSnapshot:
    memory = snapshot.memory.model_copy(
        update={"cgroup_available_bytes": measured(available, "bytes")}
    )
    return snapshot.model_copy(update={"memory": memory})


def with_pressure(snapshot: ResourceSnapshot, **percent: float) -> ResourceSnapshot:
    pressure = snapshot.pressure.model_copy(
        update={f"{name}_percent": measured(value, "percent") for name, value in percent.items()}
    )
    return snapshot.model_copy(update={"pressure": pressure})


async def eventually(condition) -> None:
    with anyio.fail_after(5):
        while not condition():  # noqa: ASYNC110 - polls controller state observed by tests
            await anyio.sleep(0.005)


@pytest.mark.anyio
async def test_recommendation_uses_capacity_bounds_and_reservations(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        recommendation = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=32
            )
        )
        assert recommendation.recommended_limit == recommendation.estimated_limit == 3
        assert recommendation.limiting_resource == "memory"
        assert recommendation.capacity_known
        assert recommendation.confidence == pytest.approx(0.7)
        assert recommendation.snapshot_id == snapshot.id
        assert recommendation.safety_margin == 0

        capped = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=2
            )
        )
        assert capped.recommended_limit == 2
        assert capped.limiting_resource == "requested_maximum"

        lease = await manager.reserve(
            ReservationRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
        )
        reduced = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=32
            )
        )
        assert reduced.recommended_limit == 2
        await manager.release(LeaseReferenceRequest(lease_id=lease.id))

        none_left = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(
                    {"memory": 4 * GB, "safety_margin": 0}
                ),
                min_concurrency=2,
                max_concurrency=8,
            )
        )
        assert none_left.estimated_limit == 0
        assert none_left.recommended_limit == 2
        assert "minimum" in none_left.reason

        with pytest.raises(ValueError, match="bounds"):
            await manager.recommend_concurrency(
                ConcurrencyRecommendationRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY),
                    min_concurrency=3,
                    max_concurrency=2,
                )
            )
        with pytest.raises(ValueError, match="bounds"):
            await manager.recommend_concurrency(
                ConcurrencyRecommendationRequest.model_validate(
                    {"requirements": MEMORY, "min_concurrency": 0}
                )
            )
        for bad in (True, 2.0, 2.5, "2"):
            with pytest.raises(TypeError, match="integers"):
                await manager.recommend_concurrency(
                    ConcurrencyRecommendationRequest(
                        requirements=WorkloadRequirements.model_validate(MEMORY),
                        min_concurrency=bad,
                    )
                )  # type: ignore[arg-type]
            with pytest.raises(TypeError, match="integers"):
                await manager.recommend_concurrency(
                    ConcurrencyRecommendationRequest(
                        requirements=WorkloadRequirements.model_validate(MEMORY),
                        max_concurrency=bad,
                    )
                )  # type: ignore[arg-type]
            with pytest.raises(TypeError, match="integers"):
                manager.adaptive_concurrency(
                    AdaptiveConcurrencyRequest(
                        requirements=WorkloadRequirements.model_validate(MEMORY),
                        max_concurrency=bad,
                    )
                )  # type: ignore[arg-type]
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_adaptive_request_returns_the_managed_controller(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        controller = manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(requirements=WorkloadRequirements(memory="1MiB"))
        )
        assert isinstance(controller, ConcurrencyController)
        async with controller as entered:
            assert entered is controller
            async with controller.slot():
                assert controller.state.active_count == 1
        assert controller.state.closed
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_adaptive_controller_rejects_overlapping_context_entry(
    snapshot: ResourceSnapshot, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(snapshot, settings())
    controller = manager.adaptive_concurrency(
        AdaptiveConcurrencyRequest(requirements=WorkloadRequirements(memory="1MiB"))
    )
    started = anyio.Event()
    resume = anyio.Event()
    adjust = controller.adjust

    async def delayed_adjust() -> ConcurrencyState:
        started.set()
        await resume.wait()
        return await adjust()

    async def enter() -> None:
        async with controller:
            pass

    monkeypatch.setattr(controller, "adjust", delayed_adjust)
    try:
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(enter)
            await started.wait()
            try:
                with pytest.raises(ManagerStateError, match="cannot be reused"):
                    await controller.__aenter__()
            finally:
                resume.set()
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_adaptive_controller_entry_loses_race_with_manager_shutdown(
    snapshot: ResourceSnapshot, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(snapshot, settings())
    controller = manager.adaptive_concurrency(
        AdaptiveConcurrencyRequest(requirements=WorkloadRequirements(memory="1MiB"))
    )
    adjusted = anyio.Event()
    resume = anyio.Event()
    adjust = controller.adjust
    outcomes: list[str] = []

    async def delayed_adjust() -> ConcurrencyState:
        state = await adjust()
        adjusted.set()
        await resume.wait()
        return state

    async def enter() -> None:
        try:
            async with controller:
                outcomes.append("entered")
        except ManagerStateError:
            outcomes.append("closed")

    monkeypatch.setattr(controller, "adjust", delayed_adjust)
    try:
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(enter)
            await adjusted.wait()
            try:
                await manager.close()
            finally:
                resume.set()
        assert outcomes == ["closed"]
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_controller_state_is_detached_from_internal_capacity(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(requirements=WorkloadRequirements(memory="1MiB"))
        ) as controller:
            state = controller.state
            assert state.capacity is not None
            assert state.capacity.available
            state.capacity.available.clear()
            state.pressure_percent["cpu"] = -1
            current = controller.state
            assert current.capacity is not None
            assert current.capacity.available
            assert current.pressure_percent.get("cpu") != -1
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_controller_rejection_does_not_expose_internal_capacity(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements(memory="1MiB"),
                max_concurrency=1,
                max_waiters=1,
            )
        ) as controller:

            async def waiting() -> None:
                async with controller.slot():
                    pass

            async with controller.slot(), anyio.create_task_group() as tasks:
                tasks.start_soon(waiting)
                with anyio.fail_after(3):
                    while controller.state.pending_count != 1:
                        await anyio.lowlevel.checkpoint()
                with pytest.raises(AdmissionRejectedError) as rejected:
                    async with controller.slot():
                        pass
                assert rejected.value.decision.capacity.available
                rejected.value.decision.capacity.available.clear()
                state = controller.state
                assert state.capacity is not None
                assert state.capacity.available
                tasks.cancel_scope.cancel()
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_worker_recommendations_follow_workload_requirements(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(
        snapshot,
        settings(
            network_capacity_bytes_per_second=1_010,
            disk_read_capacity_bytes_per_second=1_010,
            disk_write_capacity_bytes_per_second=1_020,
        ),
    )
    try:
        cpu = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(
                    {"cpu": 0.5, "safety_margin": 0, "profile": WorkloadProfile.CPU_BOUND}
                ),
                max_concurrency=32,
            )
        )
        assert cpu.limiting_resource == "cpu"
        assert cpu.recommended_limit == 3
        io = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(
                    {"memory": 100_000_000, "safety_margin": 0, "profile": "io-bound"}
                ),
                max_concurrency=32,
            )
        )
        assert io.recommended_limit == 30
        assert io.limiting_resource == "memory"
        network = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(
                    {
                        "network_bytes_per_second": 100,
                        "safety_margin": 0,
                        "profile": "network-bound",
                    }
                ),
                max_concurrency=200,
            )
        )
        assert network.recommended_limit == 10
        assert any("does not determine request concurrency" in a for a in network.assumptions)
        disk = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(
                    {
                        "disk_read_bytes_per_second": 100,
                        "disk_write_bytes_per_second": 200,
                        "safety_margin": 0,
                        "profile": WorkloadProfile.DISK_BOUND,
                    }
                ),
                max_concurrency=40,
            )
        )
        assert (disk.recommended_limit, disk.limiting_resource) == (5, "disk_write")
        assert any("queue depth" in a for a in disk.assumptions)
        assert any("latency" in a.lower() for a in disk.assumptions)
        mixed = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(
                    {"cpu": 0.25, "memory": 600_000_000, "safety_margin": 0, "profile": "mixed"}
                ),
                max_concurrency=32,
            )
        )
        assert (mixed.recommended_limit, mixed.limiting_resource) == (5, "memory")

        use(manager, with_pressure(snapshot, io=50))
        pressured = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(
                    {"disk_read_bytes_per_second": 100, "safety_margin": 0}
                ),
                max_concurrency=40,
            )
        )
        assert pressured.recommended_limit == 5
        use(manager, with_pressure(snapshot, memory=50))
        assert (
            await manager.recommend_concurrency(
                ConcurrencyRecommendationRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY)
                )
            )
        ).recommended_limit == 1
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_unknown_stale_and_accelerator_capacity_is_never_unlimited(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        cases: tuple[tuple[dict[str, object], str], ...] = (
            ({"network_bytes_per_second": 1_000}, "network"),
            ({"disk_write_bytes_per_second": 1_000}, "disk_write"),
        )
        for requirements, resource in cases:
            unknown = await manager.recommend_concurrency(
                ConcurrencyRecommendationRequest(
                    requirements=WorkloadRequirements.model_validate(requirements),
                    min_concurrency=2,
                    max_concurrency=50,
                )
            )
            assert not unknown.capacity_known
            assert unknown.estimated_limit is None
            assert unknown.recommended_limit == 2
            assert unknown.confidence == 0
            assert unknown.limiting_resource == resource
            assert "ceiling" in unknown.reason

        use(manager, stale_memory(snapshot))
        stale_result = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=10
            )
        )
        assert not stale_result.capacity_known
        assert stale_result.recommended_limit == 1

        use(manager, snapshot)
        accelerator = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate({"accelerator_count": 1})
            )
        )
        assert accelerator.recommended_limit == 1
        assert accelerator.limiting_resource == "accelerators"

        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(
                    {"network_bytes_per_second": 1_000}
                )
            )
        ) as limiter:
            with pytest.raises(AdmissionRejectedError):
                async with limiter.slot():
                    pass
            assert limiter.state.active_count == 0
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_container_limits_bound_recommendations(snapshot: ResourceSnapshot) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        result = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=WorkloadRequirements.model_validate({"cpu": 1, "safety_margin": 0}),
                max_concurrency=16,
            )
        )
        assert result.recommended_limit == 1
        assert result.limiting_resource == "cpu"
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_slots_hold_leases_and_reduced_limits_do_not_cancel_work(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=8
            )
        ) as controller:
            assert controller.state.current_limit == 3
            assert "Initial limit" in controller.state.adjustment_reason
            release = anyio.Event()
            finished: list[int] = []

            async def work(index: int) -> None:
                async with controller.slot() as decision:
                    assert decision.accepted
                    await release.wait()
                    finished.append(index)

            async with anyio.create_task_group() as group:
                for index in range(2):
                    group.start_soon(work, index)
                await eventually(lambda: controller.state.active_count == 2)
                assert (
                    await manager.capacity(
                        CapacityRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
                    )
                ).max_concurrency == 1

                use(manager, with_memory(snapshot, GB))
                state = await controller.adjust()
                assert state.current_limit == 2
                assert state.active_count == 2
                assert state.available_permits == 0
                assert (state.history[-1].previous_limit, state.history[-1].new_limit) == (3, 2)

                controller.signal_overload(OverloadFeedback(reason="timeouts increased"))
                assert controller.current_limit == 1
                assert controller.state.active_count == 2

                group.start_soon(work, 2)
                await eventually(lambda: controller.state.pending_count == 1)
                assert finished == []
                release.set()
            assert sorted(finished) == [0, 1, 2]
            assert controller.state.active_count == 0
            assert (
                await manager.capacity(
                    CapacityRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
                )
            ).max_concurrency == 1
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_increases_need_hysteresis_and_the_adjustment_interval(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(
        with_memory(snapshot, 2 * GB), settings(concurrency_increase_step=2)
    )
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY),
                min_concurrency=1,
                max_concurrency=5,
            )
        ) as controller:
            # Whole-second fake time keeps elapsed intervals exact in floating point.
            now = [float(math.ceil(time.monotonic()))]
            controller._clock = lambda: now[0]
            assert controller.current_limit == 2
            use(manager, with_memory(snapshot, 10 * GB))
            assert (await controller.adjust()).current_limit == 2
            assert "confirmed" in controller.state.adjustment_reason
            assert (await controller.adjust()).current_limit == 2
            now[0] += 60
            assert (await controller.adjust()).current_limit == 4
            now[0] += 60
            first = await controller.adjust()
            state = await controller.adjust()
            assert state.current_limit == 5, (first.adjustment_reason, state.adjustment_reason)
            assert state.limiting_resource == "requested_maximum"
            assert [item.new_limit for item in state.history] == [2, 4, 5]

            with pytest.raises(TypeError, match="OverloadFeedback"):
                controller.signal_overload("timeouts increased")  # type: ignore[arg-type]
            assert controller.current_limit == 5

            controller.signal_overload(OverloadFeedback(reason="remote service returned HTTP 429"))
            assert controller.current_limit == 2
            assert "HTTP 429" in controller.state.adjustment_reason
            controller.signal_overload(OverloadFeedback())
            controller.signal_overload(OverloadFeedback())
            assert controller.current_limit == 1

            use(manager, with_memory(snapshot, 0))
            assert (await controller.adjust()).current_limit == 1
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_unknown_or_degraded_measurements_hold_the_limit(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(with_memory(snapshot, 2 * GB), settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=10
            )
        ) as controller:
            controller._clock = lambda: time.monotonic() + 3600
            use(manager, stale_memory(snapshot))
            for _ in range(3):
                state = await controller.adjust()
            assert state.current_limit == 2
            assert state.confidence == 0
            assert "Holding" in state.adjustment_reason

            degraded = snapshot.overhead.model_copy(update={"degraded": True})
            use(manager, with_memory(snapshot, 9 * GB).model_copy(update={"overhead": degraded}))
            for _ in range(3):
                state = await controller.adjust()
            assert state.current_limit == 2
            assert state.confidence == pytest.approx(0.35)
            assert "degraded" in state.adjustment_reason

            use(manager, with_memory(snapshot, 9 * GB))
            await controller.adjust()
            state = await controller.adjust()
            assert state.current_limit == 3
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_first_measurable_capacity_calibrates_the_limit_directly(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(stale_memory(snapshot), settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=10
            )
        ) as controller:
            assert controller.current_limit == 1
            with pytest.raises(AdmissionRejectedError):
                async with controller.slot():
                    pass
            use(manager, with_memory(snapshot, 5 * GB))
            state = await controller.adjust()
            assert state.current_limit == 5
            assert state.adjustment_reason.startswith("Calibrated")
            use(manager, stale_memory(snapshot))
            state = await controller.adjust()
            assert state.current_limit == 5
            assert "Holding" in state.adjustment_reason
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_initial_calibration_waits_for_reliable_measurements(
    snapshot: ResourceSnapshot,
) -> None:
    degraded = snapshot.overhead.model_copy(update={"degraded": True})
    manager = await start_manager(
        with_memory(snapshot, 5 * GB).model_copy(update={"overhead": degraded}),
        settings(),
    )
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=10
            )
        ) as controller:
            assert controller.current_limit == 1
            assert "Waiting for reliable" in controller.state.adjustment_reason
            use(manager, with_memory(snapshot, 5 * GB))
            state = await controller.adjust()
            assert state.current_limit == 5
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_waiters_are_bounded_fair_and_cancellation_safe(snapshot: ResourceSnapshot) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY),
                max_concurrency=1,
                max_waiters=2,
            )
        ) as controller:
            order: list[int] = []

            async def queued(index: int) -> None:
                async with controller.slot():
                    order.append(index)

            async with anyio.create_task_group() as group, controller.slot():
                group.start_soon(queued, 1)
                await eventually(lambda: controller.state.pending_count == 1)
                group.start_soon(queued, 2)
                await eventually(lambda: controller.state.pending_count == 2)
                with pytest.raises(AdmissionRejectedError, match="waiter queue is full"):
                    async with controller.slot():
                        pass
            assert order == [1, 2]

            async with controller.slot():
                with anyio.CancelScope() as scope:
                    scope.cancel()
                    async with controller.slot():
                        pytest.fail("a cancelled waiter must not be admitted")
                assert controller.state.pending_count == 0
            state = controller.state
            assert (state.active_count, state.pending_count, state.available_permits) == (0, 0, 1)
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_wait_timeout_and_slot_reuse(snapshot: ResourceSnapshot) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY),
                max_concurrency=1,
                permit_timeout_seconds=0.05,
            )
        ) as controller:
            slot = controller.slot()
            async with slot:
                with pytest.raises(AdmissionRejectedError, match="timed out") as error:
                    async with controller.slot():
                        pass
                assert error.value.timed_out
            with pytest.raises(ManagerStateError, match="reused"):
                async with slot:
                    pass
            assert controller.state.available_permits == 1
            assert (controller.state.rejected_count, controller.state.timeout_count) == (1, 1)
        with pytest.raises(ValueError, match="max_waiters"):
            manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest.model_validate(
                    {"requirements": MEMORY, "max_waiters": 0}
                )
            )
        for bad in (True, 4.0, "4"):
            with pytest.raises(TypeError, match="max_waiters"):
                manager.adaptive_concurrency(
                    AdaptiveConcurrencyRequest(
                        requirements=WorkloadRequirements.model_validate(MEMORY), max_waiters=bad
                    )
                )  # type: ignore[arg-type]
        for field in ("max_concurrency", "max_waiters", "admission_max_bypass"):
            for bad in (True, 2.0, "2"):
                with pytest.raises(ValueError, match=field):
                    ResourceConfig.model_validate({field: bad})
        with pytest.raises(ValueError, match="permit_timeout"):
            manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY),
                    permit_timeout_seconds=0,
                )
            )
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_permit_timeout_omitted_uses_default_but_none_waits(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings(concurrency_wait_timeout_seconds=0.05))
    try:
        async with (
            manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
                )
            ) as controller,
            controller.slot(),
        ):
            with pytest.raises(AdmissionRejectedError, match="timed out"):
                async with controller.slot():
                    pass

        finished = anyio.Event()
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY),
                max_concurrency=1,
                permit_timeout_seconds=None,
            )
        ) as controller:

            async def waiter() -> None:
                async with controller.slot():
                    finished.set()

            async with anyio.create_task_group() as tasks:
                async with controller.slot():
                    tasks.start_soon(waiter)
                    await eventually(lambda: controller.state.pending_count == 1)
                    with anyio.move_on_after(0.15) as observation:
                        await finished.wait()
                    assert observation.cancel_called
                    assert controller.state.pending_count == 1
                with anyio.fail_after(2):
                    await finished.wait()
            assert controller.state.available_permits == 1
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_controller_admission_timeout_is_independently_configurable(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(
        snapshot, settings(max_concurrency=1, admission_wait_timeout_seconds=0.05)
    )
    try:
        held = await manager.reserve(
            ReservationRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
        )
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:
            with pytest.raises(AdmissionRejectedError, match="timed out") as error:
                async with controller.slot():
                    pass
            assert error.value.timed_out
            assert controller.state.available_permits == 1
            assert (controller.state.rejected_count, controller.state.timeout_count) == (1, 1)

        finished = anyio.Event()
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY),
                max_concurrency=1,
                permit_timeout_seconds=None,
                admission_timeout_seconds=None,
            )
        ) as controller:

            async def waiter() -> None:
                async with controller.slot():
                    finished.set()

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(waiter)
                await eventually(lambda: controller.state.admission_waiter_count == 1)
                with anyio.fail_after(2):
                    while (await manager.admission_state()).queue_depth != 1:
                        await anyio.lowlevel.checkpoint()
                with pytest.raises(AdmissionRejectedError, match="timed out") as timed_out:
                    await manager.reserve(
                        ReservationRequest(
                            requirements=WorkloadRequirements.model_validate(MEMORY), wait=True
                        )
                    )
                assert timed_out.value.timed_out
                assert not finished.is_set()
                assert (await manager.admission_state()).queue_depth == 1
                await manager.release(LeaseReferenceRequest(lease_id=held.id))
                with anyio.fail_after(2):
                    await finished.wait()
            assert controller.state.available_permits == 1
            assert controller.state.active_count == 0
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_manager_close_wakes_controller_permit_waiters(snapshot: ResourceSnapshot) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:
            token = object()
            await controller._acquire(token)
            errors: list[Exception] = []

            async def waiter() -> None:
                try:
                    async with controller.slot():
                        pytest.fail("a closed manager must not admit new work")
                except ManagerStateError as exc:
                    errors.append(exc)

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(waiter)
                await eventually(lambda: controller.state.pending_count == 1)
                await manager.close()
                with anyio.fail_after(2):
                    await eventually(lambda: bool(errors))
            controller._limiter.release_on_behalf_of(token)
            assert controller.state.pending_count == 0
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_controller_close_cancels_indefinite_admission_wait(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings(max_concurrency=1))
    held = await manager.reserve(
        ReservationRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
    )
    stop = anyio.Event()
    errors: list[Exception] = []
    try:

        async def owner(*, task_status=anyio.TASK_STATUS_IGNORED) -> None:
            async with manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY),
                    admission_timeout_seconds=None,
                )
            ) as controller:
                task_status.started(controller)
                await stop.wait()

        async def waiter(controller) -> None:
            try:
                async with controller.slot():
                    pytest.fail("closed controller admitted work")
            except ManagerStateError as exc:
                errors.append(exc)

        async with anyio.create_task_group() as tasks:
            controller = await tasks.start(owner)
            tasks.start_soon(waiter, controller)
            await eventually(lambda: len(controller._admission_waiting) == 1)
            state = controller.state
            assert (
                state.pending_count,
                state.admission_waiter_count,
                state.total_pending_count,
            ) == (
                0,
                1,
                1,
            )
            stop.set()
            await eventually(lambda: bool(errors))
            assert controller.state.available_permits == 1
            assert controller.state.active_count == 0
        await manager.release(LeaseReferenceRequest(lease_id=held.id))
        replacement = await manager.reserve(
            ReservationRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
        )
        await manager.release(LeaseReferenceRequest(lease_id=replacement.id))
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_cancel_during_admission_releases_controller_permit(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings(max_concurrency=1))
    held = await manager.reserve(
        ReservationRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
    )
    scopes: list[anyio.CancelScope] = []
    done = anyio.Event()
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY),
                admission_timeout_seconds=None,
            )
        ) as controller:

            async def waiter() -> None:
                with anyio.CancelScope() as scope:
                    scopes.append(scope)
                    try:
                        async with controller.slot():
                            pytest.fail("cancelled admission was granted")
                    finally:
                        done.set()

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(waiter)
                await eventually(lambda: len(controller._admission_waiting) == 1)
                scopes[0].cancel()
                with anyio.fail_after(2):
                    await done.wait()
            assert controller.state.available_permits == 1
            assert controller.state.active_count == 0
        await manager.release(LeaseReferenceRequest(lease_id=held.id))
        replacement = await manager.reserve(
            ReservationRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
        )
        await manager.release(LeaseReferenceRequest(lease_id=replacement.id))
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_controller_shutdown_rejects_waiters_and_preserves_active_work(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        stop = anyio.Event()
        errors: list[BaseException] = []

        async def owner(*, task_status=anyio.TASK_STATUS_IGNORED) -> None:
            async with manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
                )
            ) as controller:
                task_status.started(controller)
                await stop.wait()

        async def waiter(controller) -> None:
            try:
                async with controller.slot():
                    pass
            except ManagerStateError as exc:
                errors.append(exc)

        async with anyio.create_task_group() as group:
            controller = await group.start(owner)
            held = controller.slot()
            await held.__aenter__()
            group.start_soon(waiter, controller)
            await eventually(lambda: controller.state.pending_count == 1)
            stop.set()
            await eventually(lambda: len(errors) == 1)
            assert controller.state.closed
            assert controller.state.active_count == 1
            await held.__aexit__(None, None, None)
        assert controller.state.active_count == 0
        with pytest.raises(ManagerStateError):
            async with controller.slot():
                pass
        with pytest.raises(ManagerStateError):
            await controller.adjust()
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_body_errors_propagate_without_exception_groups(snapshot: ResourceSnapshot) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        with pytest.raises(LookupError, match="body"):
            async with manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(requirements=WorkloadRequirements.model_validate(MEMORY))
            ):
                raise LookupError("body")
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_lost_slot_lease_raises_and_releases_the_permit(
    snapshot: ResourceSnapshot, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(snapshot, settings(lease_duration_seconds=0.3))
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=2
            )
        ) as controller:
            assert manager._runtime is not None
            store = manager._runtime.coordinator()._store

            def lose(owner_id: str, lease_ids: tuple[str, ...]) -> dict[str, object]:
                store.release(owner_id, lease_ids)
                return {}

            monkeypatch.setattr(store, "renew", lose)

            async def work() -> int:
                async with controller.slot():
                    await anyio.sleep_forever()
                return 1

            with pytest.raises(ReservationError, match="lease was lost"), anyio.fail_after(2):
                await work()
            state = controller.state
            assert (state.active_count, state.available_permits) == (0, state.current_limit)
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_manager_shutdown_cancels_active_slots_and_closes_controllers(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings(concurrency_adjustment_interval_seconds=0.01))
    async with manager.adaptive_concurrency(
        AdaptiveConcurrencyRequest(
            requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=2
        )
    ) as controller:
        outcome: list[str] = []

        async def active() -> None:
            try:
                async with controller.slot():
                    await anyio.sleep_forever()
            except ReservationError:
                outcome.append("lost")

        async with anyio.create_task_group() as group:
            group.start_soon(active)
            await eventually(lambda: controller.state.active_count == 1)
            await manager.close()
        assert outcome == ["lost"]
        await eventually(lambda: controller.state.closed)
        state = controller.state
        assert (state.active_count, state.available_permits) == (0, state.current_limit)


@pytest.mark.anyio
async def test_blocking_executor_submission_does_not_block_the_event_loop(
    snapshot: ResourceSnapshot,
) -> None:
    started = threading.Event()
    proceed = threading.Event()

    class BlockingSubmitExecutor(Executor):
        def submit[**P, T](
            self, function: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
        ) -> Future[T]:
            started.set()
            if not proceed.wait(3):
                raise RuntimeError("executor submission blocked the event loop")
            future: Future[T] = Future()
            future.set_result(function(*args, **kwargs))
            return future

    manager = await start_manager(snapshot, settings())
    executor = BlockingSubmitExecutor()
    results: list[int] = []
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:

            async def submit() -> None:
                results.append(await controller.run_sync(SyncCall(executor, lambda: 42)))

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(submit)
                assert await anyio.to_thread.run_sync(started.wait, 5)
                proceed.set()
            assert results == [42]
            assert controller.state.active_count == 0
    finally:
        proceed.set()
        await manager.close()


@pytest.mark.anyio
async def test_process_pool_execution_is_admitted_and_caller_owned(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    executor = ProcessPoolExecutor(max_workers=1, mp_context=multiprocessing.get_context("spawn"))
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:
            child_pid = await controller.run_sync(SyncCall(executor, os.getpid))
            assert child_pid != os.getpid()
            assert await controller.run_sync(SyncCall(executor, pow, (2, 10))) == 1024
            assert controller.state.active_count == 0
        assert await anyio.to_thread.run_sync(lambda: executor.submit(pow, 2, 3).result()) == 8
    finally:
        await anyio.to_thread.run_sync(executor.shutdown)
        await manager.close()


async def check_cancellation_during_executor_submission(
    snapshot: ResourceSnapshot, monkeypatch: pytest.MonkeyPatch, *, native: bool
) -> None:
    manager = await start_manager(snapshot, settings())
    submitting = threading.Event()
    allow_submission = threading.Event()
    worker_started = threading.Event()
    allow_completion = threading.Event()
    finished = anyio.Event()
    native_cancelled = anyio.Event()
    scopes: list[anyio.CancelScope] = []
    caller_tasks: list[asyncio.Task[object]] = []
    executor = ThreadPoolExecutor(max_workers=1)
    original_submit = executor.submit

    def work() -> None:
        worker_started.set()
        if not allow_completion.wait(10):
            raise RuntimeError("worker did not finish")

    def blocking_submit[T](
        function: Callable[..., T], /, *args: object, **kwargs: object
    ) -> Future[T]:
        submitting.set()
        if not allow_submission.wait(10):
            raise RuntimeError("submission was not released")
        future = original_submit(function, *args, **kwargs)
        if not worker_started.wait(10):
            raise RuntimeError("worker did not start")
        return future

    monkeypatch.setattr(executor, "submit", blocking_submit)
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:

            async def caller() -> None:
                with anyio.CancelScope() as scope:
                    scopes.append(scope)
                    if native:
                        task = asyncio.current_task()
                        assert task is not None
                        caller_tasks.append(task)
                    try:
                        await controller.run_sync(SyncCall(executor, work))
                    except asyncio.CancelledError:
                        if not native:
                            raise
                        native_cancelled.set()
                    finally:
                        finished.set()

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(caller)
                try:
                    assert await anyio.to_thread.run_sync(submitting.wait, 5)
                    if native:
                        caller_tasks[0].cancel()
                    else:
                        scopes[0].cancel()
                    await anyio.lowlevel.checkpoint()
                    assert not finished.is_set()
                    assert controller.state.active_count == 1
                    assert controller.state.available_permits == 0

                    allow_submission.set()
                    assert await anyio.to_thread.run_sync(worker_started.wait, 5)
                    await anyio.lowlevel.checkpoint()
                    assert not finished.is_set()
                    assert controller.state.active_count == 1
                    allow_completion.set()
                    with anyio.fail_after(5):
                        await finished.wait()
                    assert not native or native_cancelled.is_set()
                    assert controller.state.active_count == 0
                finally:
                    allow_submission.set()
                    allow_completion.set()
    finally:
        allow_submission.set()
        allow_completion.set()
        await anyio.to_thread.run_sync(executor.shutdown)
        await manager.close()


@pytest.mark.anyio
async def test_cancellation_during_executor_submission_retains_the_slot(
    snapshot: ResourceSnapshot, monkeypatch: pytest.MonkeyPatch
) -> None:
    await check_cancellation_during_executor_submission(snapshot, monkeypatch, native=False)


@pytest.mark.asyncio
async def test_native_task_cancellation_during_executor_submission_retains_the_slot(
    snapshot: ResourceSnapshot, monkeypatch: pytest.MonkeyPatch
) -> None:
    await check_cancellation_during_executor_submission(snapshot, monkeypatch, native=True)


@pytest.mark.anyio
async def test_executor_cancellation_callbacks_do_not_block_the_event_loop(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    submitted = threading.Event()
    callback_started = threading.Event()
    release_callback = threading.Event()
    callback_timed_out = threading.Event()
    finished = anyio.Event()

    class PendingExecutor(Executor):
        def submit[**P, T](
            self, function: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
        ) -> Future[T]:
            future: Future[T] = Future()

            def callback(_: Future[T]) -> None:
                callback_started.set()
                if not release_callback.wait(5):
                    callback_timed_out.set()

            future.add_done_callback(callback)
            submitted.set()
            return future

    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:
            scope = anyio.CancelScope()

            async def caller() -> None:
                with scope:
                    try:
                        await controller.run_sync(SyncCall(PendingExecutor(), lambda: 1))
                    finally:
                        finished.set()

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(caller)
                try:
                    assert await anyio.to_thread.run_sync(submitted.wait, 5)
                    scope.cancel()
                    assert await anyio.to_thread.run_sync(callback_started.wait, 10)
                    assert not callback_timed_out.is_set()
                    assert controller.state.active_count == 1
                    assert not finished.is_set()
                    release_callback.set()
                    with anyio.fail_after(5):
                        await finished.wait()
                    assert controller.state.active_count == 0
                finally:
                    release_callback.set()
    finally:
        release_callback.set()
        await manager.close()


@pytest.mark.anyio
async def test_cancellation_while_waiting_for_a_submission_worker_does_not_submit(
    snapshot: ResourceSnapshot, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(snapshot, settings())
    limiter = anyio.to_thread.current_default_thread_limiter()
    previous_tokens = limiter.total_tokens
    limiter.total_tokens = 1
    worker_held = anyio.Event()
    submission_ready = anyio.Event()
    begin_submission = anyio.Event()
    submission_finished = anyio.Event()
    release_worker = threading.Event()
    finished = anyio.Event()
    submitted = threading.Event()
    executor = ThreadPoolExecutor(max_workers=1)
    original_submit = executor.submit
    original_execute = concurrency_module._execute

    def occupy_worker() -> None:
        anyio.from_thread.run_sync(worker_held.set)
        if not release_worker.wait(10):
            raise RuntimeError("submission worker was not released")

    def record_submit[T](
        function: Callable[..., T], /, *args: object, **kwargs: object
    ) -> Future[T]:
        submitted.set()
        return original_submit(function, *args, **kwargs)

    async def gated_execute[T](call: SyncCall[T]) -> T:
        submission_ready.set()
        await begin_submission.wait()
        try:
            return await original_execute(call)
        finally:
            submission_finished.set()

    monkeypatch.setattr(executor, "submit", record_submit)
    monkeypatch.setattr(concurrency_module, "_execute", gated_execute)
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:
            scope = anyio.CancelScope()

            async def caller() -> None:
                with scope:
                    try:
                        await controller.run_sync(SyncCall(executor, lambda: None))
                    finally:
                        finished.set()

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(caller)
                await submission_ready.wait()
                tasks.start_soon(anyio.to_thread.run_sync, occupy_worker)
                await worker_held.wait()
                try:
                    begin_submission.set()
                    with anyio.fail_after(5):
                        while not limiter.statistics().tasks_waiting:
                            await anyio.lowlevel.checkpoint()
                    scope.cancel()
                    with anyio.fail_after(5):
                        await submission_finished.wait()
                    assert not submitted.is_set()
                    release_worker.set()
                    with anyio.fail_after(5):
                        await finished.wait()
                    assert controller.state.active_count == 0
                finally:
                    release_worker.set()
    finally:
        release_worker.set()
        limiter.total_tokens = previous_tokens
        await anyio.to_thread.run_sync(executor.shutdown)
        await manager.close()


@pytest.mark.anyio
async def test_manager_shutdown_keeps_the_slot_until_executor_work_finishes(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    started = threading.Event()
    allow_completion = threading.Event()
    finished = anyio.Event()
    outcomes: list[str] = []
    executor = ThreadPoolExecutor(max_workers=1)

    def work() -> None:
        started.set()
        if not allow_completion.wait(10):
            raise RuntimeError("worker did not finish")

    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:

            async def caller() -> None:
                try:
                    await controller.run_sync(SyncCall(executor, work))
                except ReservationError:
                    outcomes.append("lease lost")
                finally:
                    finished.set()

            async with anyio.create_task_group() as tasks:
                tasks.start_soon(caller)
                try:
                    assert await anyio.to_thread.run_sync(started.wait, 5)
                    await manager.close()
                    assert controller.state.active_count == 1
                    assert not finished.is_set()
                    allow_completion.set()
                    with anyio.fail_after(5):
                        await finished.wait()
                    assert outcomes == ["lease lost"]
                    assert controller.state.active_count == 0
                finally:
                    allow_completion.set()
    finally:
        allow_completion.set()
        await anyio.to_thread.run_sync(executor.shutdown)
        await manager.close()


@pytest.mark.anyio
async def test_executor_submissions_are_bounded_and_released_after_completion(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    running = 0
    peak = 0
    lock = threading.Lock()
    two_started = threading.Event()
    resume = threading.Event()

    def blocking(value: int) -> int:
        nonlocal running, peak
        with lock:
            running += 1
            peak = max(peak, running)
            if running == 2:
                two_started.set()
        if not resume.wait(5):
            raise RuntimeError("test workers did not resume")
        with lock:
            running -= 1
        return value * 2

    def failing() -> None:
        raise OSError("disk unavailable")

    executor = ThreadPoolExecutor(max_workers=8)
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY),
                max_concurrency=2,
                max_waiters=16,
            )
        ) as controller:
            results: list[int] = []

            async def submit(value: int) -> None:
                results.append(
                    await controller.run_sync(
                        SyncCall(
                            executor,
                            blocking,
                            args=(value,),
                        )
                    )
                )

            async with anyio.create_task_group() as group:
                for value in range(10):
                    group.start_soon(submit, value)
                try:
                    assert await anyio.to_thread.run_sync(two_started.wait, 5)
                finally:
                    resume.set()
            assert sorted(results) == [value * 2 for value in range(10)]
            assert peak == 2
            with pytest.raises(OSError, match="disk unavailable"):
                await controller.run_sync(SyncCall(executor, failing))
            assert controller.state.active_count == 0
        assert executor.submit(blocking, 1).result() == 2
    finally:
        resume.set()
        executor.shutdown(wait=True)
        await manager.close()


@pytest.mark.anyio
async def test_caller_cancellation_keeps_the_permit_until_the_thread_finishes(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    started = threading.Event()
    proceed = threading.Event()

    def blocking() -> str:
        started.set()
        proceed.wait(5)
        return "done"

    executor = ThreadPoolExecutor(max_workers=1)
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:
            ticks = 0
            cancelled = anyio.Event()

            async def caller(scope: anyio.CancelScope) -> None:
                with scope:
                    await controller.run_sync(SyncCall(executor, blocking))
                cancelled.set()

            async with anyio.create_task_group() as group:
                scope = anyio.CancelScope()
                group.start_soon(caller, scope)
                await anyio.to_thread.run_sync(started.wait, 5)
                scope.cancel()
                for _ in range(5):
                    ticks += 1
                    await anyio.sleep(0.01)
                assert controller.state.active_count == 1
                assert controller.state.available_permits == 0
                assert not cancelled.is_set()
                proceed.set()
            assert cancelled.is_set()
            assert ticks == 5
            assert controller.state.active_count == 0

        executor.shutdown(wait=True)
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=1
            )
        ) as controller:
            with pytest.raises(RuntimeError):
                await controller.run_sync(SyncCall(executor, blocking))
            assert controller.state.available_permits == 1
    finally:
        proceed.set()
        executor.shutdown(wait=True)
        await manager.close()


@pytest.mark.anyio
async def test_independent_controllers_share_reservation_accounting(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        async with (
            manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=8
                )
            ) as first,
            manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(
                        {"memory": GB, "cpu": 0.1, "safety_margin": 0}
                    ),
                    max_concurrency=8,
                )
            ) as second,
        ):
            assert first.current_limit == second.current_limit == 3
            async with first.slot(), first.slot():
                state = await second.adjust()
                assert state.current_limit == 1
                async with second.slot():
                    with pytest.raises(AdmissionRejectedError):
                        async with first.slot():
                            pass
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_many_tasks_across_controllers_do_not_leak_permits_or_leases(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    small: dict[str, object] = {"memory": 10_000_000, "safety_margin": 0}
    try:
        async with (
            manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(small),
                    max_concurrency=16,
                    max_waiters=200,
                )
            ) as first,
            manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(small),
                    max_concurrency=8,
                    max_waiters=200,
                )
            ) as second,
        ):
            peaks = {id(first): 0, id(second): 0}

            async def work(controller) -> None:
                async with controller.slot():
                    peaks[id(controller)] = max(
                        peaks[id(controller)], controller.state.active_count
                    )
                    await anyio.lowlevel.checkpoint()

            async with anyio.create_task_group() as group:
                for index in range(300):
                    group.start_soon(work, first if index % 2 else second)
            assert peaks[id(first)] <= 16
            assert peaks[id(second)] <= 8
            for controller in (first, second):
                state = controller.state
                assert (state.active_count, state.pending_count) == (0, 0)
                assert state.available_permits == state.current_limit
                assert len(state.history) <= manager.config.concurrency_history_size
        assert (
            await manager.capacity(
                CapacityRequest(requirements=WorkloadRequirements.model_validate(small))
            )
        ).max_concurrency == manager.config.max_concurrency
    finally:
        await manager.close()


@pytest.mark.anyio
async def test_adjustment_overhead_and_history_are_bounded(snapshot: ResourceSnapshot) -> None:
    manager = await start_manager(snapshot, settings(concurrency_history_size=4))
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=3
            )
        ) as controller:
            # Whole-second fake time keeps elapsed intervals exact in floating point.
            now = [float(math.ceil(time.monotonic()))]
            controller._clock = lambda: now[0]
            started = time.perf_counter()
            for _ in range(20):
                controller.signal_overload(OverloadFeedback())
                now[0] += 60
                await controller.adjust()
                await controller.adjust()
            elapsed = time.perf_counter() - started
            assert elapsed / 40 < 0.05
            state = controller.state
            assert len(state.history) == 4
            assert isinstance(state, ConcurrencyState)
            assert set(state.pressure_percent) == {"cpu", "memory", "io"}
    finally:
        await manager.close()


def test_asyncio_application_usage_keeps_the_event_loop_responsive(
    snapshot: ResourceSnapshot,
) -> None:
    import asyncio

    async def main() -> tuple[int, int]:
        manager = await start_manager(snapshot, settings())
        ticks = 0
        stop = asyncio.Event()

        async def ticker() -> None:
            nonlocal ticks
            while not stop.is_set():
                ticks += 1
                await asyncio.sleep(0.005)

        try:
            with ThreadPoolExecutor(max_workers=2) as executor:
                async with manager.adaptive_concurrency(
                    AdaptiveConcurrencyRequest(
                        requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=2
                    )
                ) as controller:
                    tick_task = asyncio.create_task(ticker())
                    results = await asyncio.gather(
                        *(
                            controller.run_sync(
                                SyncCall(
                                    executor,
                                    time.sleep,
                                    args=(0.05,),
                                )
                            )
                            for _ in range(4)
                        )
                    )
                    stop.set()
                    await tick_task
            return len(results), ticks
        finally:
            await manager.close()

    count, ticks = asyncio.run(main())
    assert count == 4
    assert ticks >= 5


def test_workload_requirements_accept_the_disk_profile() -> None:
    requirements = WorkloadRequirements(disk_read_bytes_per_second=1, profile="disk-bound")
    assert requirements.profile == WorkloadProfile.DISK_BOUND
    with pytest.raises(ValueError, match="at least one resource requirement"):
        WorkloadRequirements(profile="io-bound")


@pytest.mark.anyio
async def test_run_sync_holds_the_reservation_until_a_cancelled_worker_finishes(
    snapshot: ResourceSnapshot, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = await start_manager(snapshot, settings())
    started = threading.Event()
    proceed = threading.Event()
    cancellation_observed = anyio.Event()
    executor = ThreadPoolExecutor(max_workers=1)
    cancel_future = concurrency_module._cancel_future

    async def observe_cancellation(future: Future[object]) -> None:
        await cancel_future(future)
        if future.running():
            cancellation_observed.set()

    monkeypatch.setattr(concurrency_module, "_cancel_future", observe_cancellation)

    def blocking() -> None:
        started.set()
        proceed.wait(5)

    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=2
            )
        ) as controller:
            with pytest.raises(RuntimeError, match="from_thread"):
                await anyio.to_thread.run_sync(controller.signal_overload, OverloadFeedback())
            async with anyio.create_task_group() as group:
                running = anyio.CancelScope()
                queued = anyio.CancelScope()

                async def call(scope: anyio.CancelScope) -> None:
                    with scope:
                        await controller.run_sync(SyncCall(executor, blocking))

                group.start_soon(call, running)
                assert await anyio.to_thread.run_sync(started.wait, 5)
                group.start_soon(call, queued)
                await eventually(lambda: controller.state.active_count == 2)
                queued.cancel()
                await eventually(lambda: controller.state.active_count == 1)
                running.cancel()
                with anyio.fail_after(2):
                    await cancellation_observed.wait()
                state = await manager.admission_state()
                assert (controller.state.active_count, state.active_reservations) == (1, 1)
                proceed.set()
            assert controller.state.active_count == 0
            assert (await manager.admission_state()).active_reservations == 0
    finally:
        proceed.set()
        executor.shutdown(wait=True)
        await manager.close()


@pytest.mark.anyio
async def test_adaptive_controller_operations_reject_foreign_threads(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())

    async def foreign(call: Callable[[], Awaitable[object]]) -> None:
        # A separate event loop in a worker thread: a real but unsupported caller.
        with pytest.raises(RuntimeError, match="from_thread"):
            await anyio.to_thread.run_sync(anyio.run, call)

    try:
        context = manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=2
            )
        )
        async with context as controller:
            slot = controller.slot()
            await slot.__aenter__()
            before = controller.state
            with pytest.raises(RuntimeError, match="from_thread"):
                await anyio.to_thread.run_sync(lambda: controller.state)
            with pytest.raises(RuntimeError, match="from_thread"):
                await anyio.to_thread.run_sync(lambda: controller.current_limit)
            await foreign(controller.adjust)
            await foreign(lambda: slot.__aexit__(None, None, None))
            await foreign(lambda: context.__aexit__(None, None, None))
            state = controller.state
            assert (state.active_count, state.closed) == (1, False)
            assert (state.available_permits, state.history) == (
                before.available_permits,
                before.history,
            )
            assert (await manager.admission_state()).active_reservations == 1
            await slot.__aexit__(None, None, None)
            await controller.adjust()
        assert controller.state.closed
        assert (await manager.admission_state()).active_reservations == 0
    finally:
        await manager.close()


def non_daemon_threads() -> set[threading.Thread]:
    return {thread for thread in threading.enumerate() if not thread.daemon}


def _internals(controller: ConcurrencyController) -> tuple[object, ...]:
    # Read raw attributes: owner-only accessors are deliberately unusable off the loop.
    return (
        controller._limiter.total_tokens,
        controller._limiter.borrowed_tokens,
        controller._active,
        controller._leased,
        len(controller._waiting),
        len(controller._admission_waiting),
        tuple(controller._history),
        controller._reason,
        controller._closed,
        controller._last_change,
    )


def _owner_only_adaptive_calls(
    controller: ConcurrencyController,
) -> dict[str, Callable[[], Awaitable[object]]]:
    async def state() -> object:
        return controller.state

    async def current_limit() -> object:
        return controller.current_limit

    async def overload() -> None:
        controller.signal_overload(OverloadFeedback())

    async def slot() -> None:
        async with controller.slot():
            pass

    return {
        "state": state,
        "current_limit": current_limit,
        "adjust": controller.adjust,
        "signal_overload": overload,
        "slot": slot,
    }


def _adaptive_controller_from_ended_loop(
    snapshot: ResourceSnapshot, backend: str
) -> ConcurrencyController:
    """Bind a controller in loop A, use it there, then let loop A end."""
    bound: list[ConcurrencyController] = []

    async def loop_a() -> None:
        manager = await start_manager(snapshot, settings())
        try:
            async with manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=2
                )
            ) as controller:
                async with controller.slot():
                    pass
                await controller.adjust()
                bound.append(controller)
            assert controller._limiter.borrowed_tokens == 0
            assert (await manager.admission_state()).active_reservations == 0
        finally:
            await manager.close()

    anyio.run(loop_a, backend=backend)
    return bound[0]


@pytest.mark.parametrize(
    "operation", ["state", "current_limit", "adjust", "signal_overload", "slot"]
)
@pytest.mark.parametrize("caller", ["same_thread", "other_thread"])
def test_adaptive_controller_rejects_other_loops_after_its_loop_ends(
    snapshot: ResourceSnapshot, anyio_backend: str, caller: str, operation: str
) -> None:
    threads = non_daemon_threads()
    controller = _adaptive_controller_from_ended_loop(snapshot, anyio_backend)
    before = _internals(controller)
    call = _owner_only_adaptive_calls(controller)[operation]

    async def loop_b() -> None:
        tasks = {task.id for task in anyio.get_running_tasks()}
        with pytest.raises(RuntimeError, match="from_thread"):
            await call()
        assert {task.id for task in anyio.get_running_tasks()} == tasks

    if caller == "same_thread":
        anyio.run(loop_b, backend=anyio_backend)
    else:
        with ThreadPoolExecutor(1) as pool:
            pool.submit(anyio.run, loop_b, backend=anyio_backend).result()

    # The rejection changed nothing and left no borrowers, waiters, or threads behind.
    assert _internals(controller) == before
    assert controller._limiter.borrowed_tokens == 0
    assert not controller._waiting and not controller._admission_waiting
    # AnyIO signals its worker to exit when the loop closes, but does not join it.
    for thread in non_daemon_threads() - threads:
        thread.join(timeout=5)
    assert not non_daemon_threads() - threads


def test_adaptive_controller_rejects_a_running_loop_in_another_thread(
    snapshot: ResourceSnapshot, anyio_backend: str
) -> None:
    async def main() -> None:
        manager = await start_manager(snapshot, settings())
        try:
            async with manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=2
                )
            ) as controller:
                await controller.adjust()
                before = _internals(controller)
                for name, call in _owner_only_adaptive_calls(controller).items():
                    with pytest.raises(RuntimeError, match="from_thread"):
                        await anyio.to_thread.run_sync(
                            lambda call=call: anyio.run(call, backend=anyio_backend)
                        )
                    assert _internals(controller) == before, name
                assert (await manager.admission_state()).active_reservations == 0
        finally:
            await manager.close()

    anyio.run(main, backend=anyio_backend)


@pytest.mark.anyio
async def test_adaptive_controller_operations_work_on_the_owning_loop(
    snapshot: ResourceSnapshot,
) -> None:
    manager = await start_manager(snapshot, settings())
    try:
        async with manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements.model_validate(MEMORY), max_concurrency=4
            )
        ) as controller:
            initial = controller.current_limit
            assert controller.state.current_limit == initial > 1
            adjusted = await controller.adjust()
            assert adjusted.current_limit == controller.current_limit == initial
            async with controller.slot():
                assert controller.state.active_count == 1
            controller.signal_overload(OverloadFeedback(reason="test overload"))
            state = controller.state
            assert state.current_limit == initial // 2
            assert state.history[-1].previous_limit == initial
            assert state.history[-1].new_limit == initial // 2
            assert state.adjustment_reason == "Decreased multiplicatively: test overload"
            assert (state.active_count, state.available_permits) == (0, initial // 2)
        assert controller.state.closed
        assert controller._limiter.borrowed_tokens == 0
        assert (await manager.admission_state()).active_reservations == 0
    finally:
        await manager.close()
