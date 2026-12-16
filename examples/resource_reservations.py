"""Acquire and release an interpreter-local lease. Requires: pip install resourcera."""

import anyio

from resourcera import (
    AdmissionRejectedError,
    LeaseReferenceRequest,
    ReservationError,
    ReservationRequest,
    ResourceManager,
    WorkloadRequirements,
)


async def main() -> None:
    async with ResourceManager() as resources:
        try:
            lease = await resources.reserve(
                ReservationRequest(requirements=WorkloadRequirements(memory="32MiB"))
            )
        except AdmissionRejectedError as error:
            print("Reservation rejected:", error.decision.reason)
            return
        reference = LeaseReferenceRequest(lease_id=lease.id)
        try:
            print("Lease:", lease.id, "expires:", lease.expires_at)
            lease = await resources.renew(reference)
            print("Renewed until:", lease.expires_at)
            print("Current lease:", (await resources.reservation(reference)).id)
        except ReservationError as error:
            print("Lease lost; stop the workload:", error)
        finally:
            try:
                await resources.release(reference)
            except ReservationError as error:
                print("Lease could not be released:", error)


if __name__ == "__main__":
    anyio.run(main)
