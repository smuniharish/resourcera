import asyncio
import sys
from collections.abc import Callable, Sequence

import anyio
import pytest
from refresh_engine import RefreshStatus

from resourcera._subprocess import decode_worker_report, run_worker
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
            await self.wait()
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
            await self.wait()
            self.closed = True

    process = Process()

    async def open_process(*args: object, **kwargs: object) -> Process:
        return process

    monkeypatch.setattr(anyio, "open_process", open_process)
    with pytest.raises(ProviderError, match="no output stream"):
        await run_worker("unused", ResourceConfig())
    assert process.returncode == 0
    assert process.closed


type WorkerCommand = Callable[[str], tuple[list[anyio.abc.Process], anyio.Event]]


@pytest.fixture
def worker_command(monkeypatch: pytest.MonkeyPatch) -> WorkerCommand:
    original = anyio.open_process

    def install(source: str) -> tuple[list[anyio.abc.Process], anyio.Event]:
        children: list[anyio.abc.Process] = []
        spawned = anyio.Event()

        async def open_process(
            command: Sequence[str], *, stdin: int, stdout: int, stderr: int
        ) -> anyio.abc.Process:
            process = await original(
                [sys.executable, "-c", source], stdin=stdin, stdout=stdout, stderr=stderr
            )
            children.append(process)
            spawned.set()
            return process

        monkeypatch.setattr(anyio, "open_process", open_process)
        return children, spawned

    return install


@pytest.mark.anyio
@pytest.mark.parametrize("warning_count", [0, 3000])
async def test_worker_json_is_independent_of_stderr_and_retained_state(
    worker_command: WorkerCommand, warning_count: int
) -> None:
    payload = b'{"items":{},"complete":true}'
    children, _ = worker_command(
        f"import sys; sys.stderr.write('provider warning\\n' * {warning_count}); "
        f"sys.stdout.buffer.write({payload!r})"
    )
    config = ResourceConfig(managed_state_budget_bytes=1, provider_stdout_limit_bytes=len(payload))
    with anyio.fail_after(10):
        output = await run_worker("test-worker", config)
    assert output == payload
    assert decode_worker_report(InventoryReport, output, "test-worker").complete
    assert children[0].returncode == 0


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("source", "message"),
    [
        ("pass", "empty stdout"),
        ("import sys; sys.stdout.write('x' * 262144)", "stdout output budget"),
        ("import sys; sys.stderr.write('x' * 262144)", "stderr output budget"),
        ("import os; os._exit(17)", "exited with status 17"),
        ("import sys; sys.exit('private diagnostic')", "exited with status 1"),
    ],
)
async def test_worker_errors_are_explicit_and_child_is_reaped(
    worker_command: WorkerCommand, source: str, message: str
) -> None:
    children, _ = worker_command(source)
    config = ResourceConfig(provider_stdout_limit_bytes=128, provider_stderr_limit_bytes=128)
    with anyio.fail_after(10), pytest.raises(ProviderError, match=message) as error:
        await run_worker("test-worker", config)
    assert "private diagnostic" not in str(error.value)
    assert children[0].returncode is not None


@pytest.mark.parametrize("payload", [b'private log\n{"items":{},"complete":true}', b'{"items":3}'])
def test_invalid_worker_json_does_not_expose_raw_payload(payload: bytes) -> None:
    with pytest.raises(ProviderError, match="invalid JSON report") as error:
        decode_worker_report(InventoryReport, payload, "test-worker")
    assert "private log" not in str(error.value)
    assert error.value.__suppress_context__


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("provider_stdout_limit_bytes", 0),
        ("provider_stdout_limit_bytes", 16 * 1024 * 1024 + 1),
        ("provider_stdout_limit_bytes", True),
        ("provider_stderr_limit_bytes", 1.0),
        ("provider_stderr_limit_bytes", 1024 * 1024 + 1),
    ],
)
def test_worker_limits_reject_invalid_values(field: str, value: object) -> None:
    with pytest.raises(ValueError, match=field):
        ResourceConfig.model_validate({field: value})


@pytest.mark.anyio
async def test_cancelling_running_worker_reaps_child(worker_command: WorkerCommand) -> None:
    children, spawned = worker_command("import time; time.sleep(30)")

    async def run() -> None:
        await run_worker("test-worker", ResourceConfig(provider_timeout_seconds=20))

    with anyio.fail_after(10), anyio.CancelScope() as scope:
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(run)
            await spawned.wait()
            assert children[0].returncode is None
            scope.cancel()
    assert children[0].returncode is not None


@pytest.mark.asyncio
async def test_native_task_cancellation_reaps_worker(worker_command: WorkerCommand) -> None:
    children, spawned = worker_command("import time; time.sleep(30)")
    task = asyncio.create_task(run_worker("test-worker", ResourceConfig()))
    with anyio.fail_after(10):
        await spawned.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert children[0].returncode is not None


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
