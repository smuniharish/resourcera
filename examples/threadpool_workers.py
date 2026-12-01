"""Size a ThreadPoolExecutor and bound its submissions. Requires: pip install resourcera."""

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import anyio

from resourcera import (
    AdaptiveConcurrencyRequest,
    AdmissionRejectedError,
    ConcurrencyRecommendationRequest,
    ResourceConfig,
    ResourceManager,
    SyncCall,
    WorkloadRequirements,
)


def blocking_read(number: int) -> str:
    return f"item-{number}: {len(Path(__file__).read_bytes())} bytes"


async def main() -> None:
    async with ResourceManager(ResourceConfig(scope="machine")) as manager:
        requirements = WorkloadRequirements(memory="64MiB", profile="io-bound")
        recommendation = await manager.recommend_concurrency(
            ConcurrencyRecommendationRequest(
                requirements=requirements,
                min_concurrency=1,
                max_concurrency=16,
            )
        )
        print("Recommended workers:", recommendation.recommended_limit)
        print("Limiting resource:", recommendation.limiting_resource)
        print("Reason:", recommendation.reason)

        # The application owns the executor; RESOURCERA never shuts it down.
        executor = ThreadPoolExecutor(max_workers=recommendation.recommended_limit)
        try:
            async with manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=requirements,
                    max_concurrency=recommendation.recommended_limit,
                    permit_timeout_seconds=5,
                    admission_timeout_seconds=1,
                )
            ) as controller:
                results: list[str] = []

                async def submit(number: int) -> None:
                    try:
                        results.append(
                            await controller.run_sync(
                                SyncCall(
                                    executor=executor,
                                    function=blocking_read,
                                    args=(number,),
                                )
                            )
                        )
                    except AdmissionRejectedError as error:
                        print("Item rejected:", number, error.decision.reason)

                async with anyio.create_task_group() as tasks:
                    for number in range(8):
                        tasks.start_soon(submit, number)
                print("Completed submissions:", len(results))
                print("Permits in use after completion:", controller.state.active_count)
        finally:
            await anyio.to_thread.run_sync(executor.shutdown)


if __name__ == "__main__":
    anyio.run(main)
