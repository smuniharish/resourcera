"""Admit a bounded workload or explain rejection. Requires: pip install resourcera."""

import anyio

from resourcera import (
    AdmissionRejectedError,
    AdmissionRequest,
    ResourceManager,
    WorkloadRequirements,
)


async def main() -> None:
    async with ResourceManager() as resources:
        try:
            async with resources.admission(
                AdmissionRequest(requirements=WorkloadRequirements(memory="32MiB"), wait=True)
            ) as decision:
                print("Accepted:", decision.lease_id, decision.reason)
                await anyio.lowlevel.checkpoint()
        except AdmissionRejectedError as error:
            print("Rejected:", error.decision.reason)


if __name__ == "__main__":
    anyio.run(main)
