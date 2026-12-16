"""Bound network operations by a declared bandwidth budget. Requires: pip install resourcera."""

import anyio

from resourcera import (
    AdaptiveConcurrencyRequest,
    AdmissionRejectedError,
    OverloadFeedback,
    ResourceConfig,
    ResourceManager,
    WorkloadRequirements,
)

# Interface bandwidth alone does not determine safe request concurrency. Estimate each
# operation's bandwidth from its payload size and expected duration, and keep the
# application's own connection-pool or API rate limits as the maximum.
BYTES_PER_OPERATION = 2_000_000
EXPECTED_SECONDS = 0.5
CONNECTION_POOL_LIMIT = 50


async def fake_request(number: int) -> int:
    await anyio.lowlevel.checkpoint()
    return number


async def main() -> None:
    config = ResourceConfig(
        network_capacity_bytes_per_second=125_000_000, disk_network_interval_seconds=1
    )
    requirements = WorkloadRequirements(
        network_bytes_per_second=BYTES_PER_OPERATION / EXPECTED_SECONDS
    )
    async with (
        ResourceManager(config) as manager,
        manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=requirements,
                max_concurrency=CONNECTION_POOL_LIMIT,
                permit_timeout_seconds=5,
                admission_timeout_seconds=1,
            )
        ) as controller,
    ):
        # Throughput needs two samples; until then the controller stays at the minimum.
        state = controller.state
        print("Network-limited concurrency:", state.current_limit)
        print("Limiting resource:", state.limiting_resource)

        async def request(number: int) -> None:
            try:
                async with controller.slot():
                    await fake_request(number)
            except AdmissionRejectedError as error:
                print("Request rejected:", number, error.decision.reason)

        async with anyio.create_task_group() as tasks:
            for number in range(10):
                tasks.start_soon(request, number)

        # Report local pressure here; remote feedback uses a separate controller.
        controller.signal_overload(
            OverloadFeedback(reason="The local network workload is overloaded.")
        )
        print("Limit after overload feedback:", controller.current_limit)


if __name__ == "__main__":
    anyio.run(main)
