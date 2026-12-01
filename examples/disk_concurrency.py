"""Bound file processing by declared disk throughput. Requires: pip install resourcera."""

import tempfile
from pathlib import Path

import anyio

from resourcera import (
    AdaptiveConcurrencyRequest,
    AdmissionRejectedError,
    ResourceConfig,
    ResourceManager,
    WorkloadRequirements,
)


async def process(path: Path) -> int:
    data = await anyio.Path(path).read_bytes()
    await anyio.Path(path.with_suffix(".out")).write_bytes(data.upper())
    return len(data)


async def main() -> None:
    # Disk throughput ceilings are not exposed portably, so declare them explicitly.
    config = ResourceConfig(
        disk_read_capacity_bytes_per_second=500_000_000,
        disk_write_capacity_bytes_per_second=200_000_000,
        disk_network_interval_seconds=1,
    )
    requirements = WorkloadRequirements(
        disk_read_bytes_per_second=50_000_000,
        disk_write_bytes_per_second=20_000_000,
        profile="disk-bound",
    )
    temporary = await anyio.to_thread.run_sync(tempfile.TemporaryDirectory)
    try:
        paths = [Path(temporary.name, f"input-{number}.txt") for number in range(6)]
        for path in paths:
            await anyio.Path(path).write_text("resourcera\n" * 100, encoding="utf-8")

        async with (
            ResourceManager(config) as manager,
            manager.adaptive_concurrency(
                AdaptiveConcurrencyRequest(
                    requirements=requirements,
                    max_concurrency=40,
                    permit_timeout_seconds=5,
                    admission_timeout_seconds=1,
                )
            ) as controller,
        ):
            # Throughput needs two samples; until then the controller stays at the minimum.
            print("Disk-limited concurrency:", controller.current_limit)
            print("Limiting resource:", controller.state.limiting_resource)
            total = 0

            async def guarded(path: Path) -> None:
                nonlocal total
                try:
                    async with controller.slot():
                        total += await process(path)
                except AdmissionRejectedError as error:
                    print("File rejected:", path.name, error.decision.reason)

            async with anyio.create_task_group() as tasks:
                for path in paths:
                    tasks.start_soon(guarded, path)
            print("Processed bytes:", total)
    finally:
        await anyio.to_thread.run_sync(temporary.cleanup)


if __name__ == "__main__":
    anyio.run(main)
