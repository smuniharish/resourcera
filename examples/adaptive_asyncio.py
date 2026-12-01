"""Replace a fixed asyncio.Semaphore with adaptive concurrency. Requires: pip install resourcera."""

import asyncio

import anyio

from resourcera import (
    AdaptiveConcurrencyRequest,
    AdmissionRejectedError,
    ResourceConfig,
    ResourceManager,
    WorkloadRequirements,
)


async def handle(number: int) -> int:
    await anyio.lowlevel.checkpoint()
    return number * 2


async def main() -> None:
    async with (
        ResourceManager(ResourceConfig(scope="machine")) as manager,
        manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements(memory="32MiB"),
                max_concurrency=20,
                permit_timeout_seconds=5,
                admission_timeout_seconds=1,
            )
        ) as controller,
    ):
        print("Initial limit:", controller.current_limit)

        async def guarded(number: int) -> int | None:
            try:
                async with controller.slot():
                    return await handle(number)
            except AdmissionRejectedError as error:
                print("Item rejected:", number, error.decision.reason)
                return None

        results = await asyncio.gather(*(guarded(number) for number in range(30)))
        print("Handled items:", sum(result is not None for result in results))
        print("Limiting resource:", controller.state.limiting_resource)


if __name__ == "__main__":
    asyncio.run(main())
