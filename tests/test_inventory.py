from collections.abc import Sequence

import anyio
import pytest
from refresh_engine import RefreshStatus

from resourcera._subprocess import run_worker
from resourcera.config import ResourceConfig
from resourcera.exceptions import ProviderError
from resourcera.inventory import InventoryRefresher, InventoryReport, probe_inventory


@pytest.mark.asyncio
async def test_refresh_preserves_inventory_when_discovery_is_incomplete() -> None:
    reports = iter(
        [
            InventoryReport(items={"cpu": {"cores": 4}, "interfaces": ["one"]}, complete=True),
            InventoryReport(items={"cpu": {"cores": 8}}, complete=False, diagnostics=("failed",)),
            InventoryReport(items={"cpu": {"cores": 8}}, complete=True),
        ]
    )

    async def probe() -> InventoryReport:
        return next(reports)

    refresher = InventoryRefresher(ResourceConfig(), probe=probe)
    try:
        first = await refresher.start()
        assert first.status is RefreshStatus.SUCCESS
        assert refresher.entries["cpu"] == {"cores": 4}
        assert refresher.entries["interfaces"] == ["one"]
        assert "configuration" in refresher.entries

        partial = await refresher.refresh()
        assert partial.status is RefreshStatus.SUCCESS
        assert refresher.complete is False
        assert refresher.entries["cpu"] == {"cores": 8}
        assert refresher.entries["interfaces"] == ["one"]
        assert refresher.diagnostics

        await refresher.refresh()
        assert refresher.entries["cpu"] == {"cores": 8}
        assert "interfaces" not in refresher.entries
    finally:
        await refresher.close()


@pytest.mark.asyncio
async def test_inventory_worker_runs_without_vendor_dependencies() -> None:
    report = await probe_inventory(ResourceConfig())
    assert "platform" in report.items
    assert "cpu" in report.items


@pytest.mark.asyncio
async def test_inventory_timeout_terminates_the_worker(monkeypatch: pytest.MonkeyPatch) -> None:
    original = anyio.open_process
    children: list[anyio.abc.Process] = []

    async def record(
        command: Sequence[str], *, stdin: int, stdout: int, stderr: int
    ) -> anyio.abc.Process:
        process = await original(command, stdin=stdin, stdout=stdout, stderr=stderr)
        children.append(process)
        return process

    monkeypatch.setattr(anyio, "open_process", record)
    with pytest.raises(ProviderError, match="timed out"):
        await probe_inventory(ResourceConfig(provider_timeout_seconds=0.001))
    assert len(children) == 1
    assert children[0].returncode is not None


@pytest.mark.anyio
async def test_cancelled_worker_does_not_spawn(monkeypatch: pytest.MonkeyPatch) -> None:
    async def open_process(*args: object, **kwargs: object) -> None:
        raise AssertionError("a cancelled worker must not be spawned")

    monkeypatch.setattr(anyio, "open_process", open_process)
    with anyio.CancelScope() as scope:
        scope.cancel()
        await run_worker("unused", ResourceConfig())


@pytest.mark.anyio
async def test_cancellation_during_worker_spawn_closes_the_child(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Process:
        returncode: int | None = None
        stdout = None
        killed = False
        closed = False

        def kill(self) -> None:
            self.killed = True
            self.returncode = -1

        async def wait(self) -> int:
            return -1

        async def aclose(self) -> None:
            self.closed = True

    process = Process()
    spawned = anyio.Event()
    proceed = anyio.Event()
    finished = anyio.Event()
    scopes: list[anyio.CancelScope] = []

    async def open_process(*args: object, **kwargs: object) -> Process:
        spawned.set()
        await proceed.wait()
        return process

    async def run() -> None:
        with anyio.CancelScope() as scope:
            scopes.append(scope)
            try:
                await run_worker("unused", ResourceConfig())
            finally:
                finished.set()

    monkeypatch.setattr(anyio, "open_process", open_process)
    async with anyio.create_task_group() as tasks:
        tasks.start_soon(run)
        with anyio.fail_after(5):
            await spawned.wait()
            scopes[0].cancel()
            proceed.set()
            await finished.wait()
    assert process.killed
    assert process.closed


@pytest.mark.anyio
async def test_worker_exit_during_kill_still_closes_transport(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class Process:
        returncode: int | None = None
        stdout = None
        closed = False

        def kill(self) -> None:
            raise ProcessLookupError

        async def wait(self) -> int:
            self.returncode = 0
            return 0

        async def aclose(self) -> None:
            self.closed = True

    process = Process()

    async def open_process(*args: object, **kwargs: object) -> Process:
        return process

    monkeypatch.setattr(anyio, "open_process", open_process)
    with pytest.raises(ProviderError, match="no output stream"):
        await run_worker("unused", ResourceConfig())
    assert process.returncode == 0
    assert process.closed


@pytest.mark.asyncio
async def test_shed_inventory_is_rebuilt_by_a_full_refresh() -> None:
    report = InventoryReport(
        items={"cpu": {"cores": 4}, "interfaces": ["one"], "filesystems": ["disk"]},
        complete=True,
    )

    async def probe() -> InventoryReport:
        return report

    refresher = InventoryRefresher(ResourceConfig(), probe=probe)
    try:
        await refresher.start()
        await refresher.shed_optional()
        assert "interfaces" not in refresher.entries
        await refresher.refresh()
        assert refresher.entries["interfaces"] == ["one"]
        assert refresher.entries["filesystems"] == ["disk"]
    finally:
        await refresher.close()
