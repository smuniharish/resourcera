# Quickstart

```python
import anyio

from resourcera import (
    AdmissionRejectedError,
    AdmissionRequest,
    CapacityRequest,
    ResourceConfig,
    ResourceManager,
    Scope,
    WorkloadRequirements,
)


async def main():
    requirements = WorkloadRequirements(memory="64MiB")
    async with ResourceManager(ResourceConfig(scope=Scope.MACHINE)) as manager:
        snapshot = await manager.snapshot()
        print(snapshot.memory.available_bytes.value)
        print(snapshot.memory.available_bytes.status)

        estimate = await manager.capacity(CapacityRequest(requirements=requirements))
        print(estimate.max_concurrency, estimate.limiting_resource)

        try:
            async with manager.admission(AdmissionRequest(requirements=requirements)) as decision:
                print("Accepted lease:", decision.lease_id)
                print("Run your workload while the lease is held.")
        except AdmissionRejectedError as error:
            print("Rejected:", error.decision.reason)


anyio.run(main)
```

The context starts and closes all owned resources. Admission is immediate by
default; it can reject during sampling warm-up, resource pressure, or a suspended
overhead budget. `snapshot()` reads a cached observation, not a fresh hardware
scan. See [admission](../guide/admission.md) for waiting and cancellation.
