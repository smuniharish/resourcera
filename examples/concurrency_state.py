"""Inspect a controller's state and adjustment history. Requires: pip install resourcera."""

import anyio

from resourcera import (
    AdaptiveConcurrencyRequest,
    AdmissionRejectedError,
    OverloadFeedback,
    ResourceConfig,
    ResourceManager,
    WorkloadRequirements,
)


async def main() -> None:
    async with (
        ResourceManager(ResourceConfig(scope="machine")) as manager,
        manager.adaptive_concurrency(
            AdaptiveConcurrencyRequest(
                requirements=WorkloadRequirements(memory="32MiB"),
                max_concurrency=10,
            )
        ) as controller,
    ):
        try:
            async with controller.slot():
                state = controller.state
                print("Current limit:", state.current_limit)
                print("Recommended limit:", state.recommended_limit)
                print("Bounds:", state.min_concurrency, state.max_concurrency)
                print("Active:", state.active_count, "pending:", state.pending_count)
                print("Available permits:", state.available_permits)
                print("Limiting resource:", state.limiting_resource)
                print("Confidence:", state.confidence)
                print("Reason:", state.adjustment_reason)
        except AdmissionRejectedError as error:
            print("Admission rejected:", error.decision.reason)

        controller.signal_overload(OverloadFeedback(reason="Local resource pressure was observed."))
        state = await controller.adjust()
        for adjustment in state.history:
            print(
                "Adjustment:",
                adjustment.previous_limit,
                "->",
                adjustment.new_limit,
                adjustment.reason,
            )


if __name__ == "__main__":
    anyio.run(main)
