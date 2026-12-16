"""Run bounded, terminable resource probes in child processes."""

from __future__ import annotations

import sys
from contextlib import suppress
from subprocess import DEVNULL, PIPE

import anyio
import anyio.lowlevel
from anyio.abc import ByteReceiveStream
from pydantic import BaseModel, ValidationError

from resourcera.config import ResourceConfig
from resourcera.exceptions import ProviderError


async def run_worker(module: str, config: ResourceConfig, *arguments: str) -> bytes:
    """Return bounded worker output, terminating the child on timeout or cancellation."""
    await anyio.lowlevel.checkpoint_if_cancelled()
    try:
        with anyio.CancelScope(shield=True):
            process = await anyio.open_process(
                [sys.executable, "-m", module, *arguments],
                stdin=DEVNULL,
                stdout=PIPE,
                stderr=PIPE,
            )
    except OSError as exc:
        raise ProviderError(f"could not start {module} ({type(exc).__name__})") from None
    output = bytearray()
    stderr_size = 0
    failure: str | None = None

    async def drain(stream: ByteReceiveStream, channel: str, limit: int) -> None:
        nonlocal stderr_size, failure
        size = 0
        try:
            while True:
                chunk = await stream.receive(min(64 * 1024, limit - size + 1))
                size += len(chunk)
                if size > limit:
                    failure = f"exceeded its {channel} output budget ({limit} bytes)"
                    break
                if channel == "stdout":
                    output.extend(chunk)
                else:
                    stderr_size = size
        except anyio.EndOfStream:
            return
        except (anyio.BrokenResourceError, anyio.ClosedResourceError, OSError):
            failure = f"could not read its {channel} stream"
        tasks.cancel_scope.cancel()

    try:
        await anyio.lowlevel.checkpoint_if_cancelled()
        with anyio.fail_after(config.provider_timeout_seconds):
            if process.stdout is None:
                raise ProviderError(f"{module} has no output stream")
            if process.stderr is None:
                raise ProviderError(f"{module} has no diagnostic stream")
            code = None
            async with anyio.create_task_group() as tasks:
                tasks.start_soon(
                    drain, process.stdout, "stdout", config.provider_stdout_limit_bytes
                )
                tasks.start_soon(
                    drain, process.stderr, "stderr", config.provider_stderr_limit_bytes
                )
                code = await process.wait()
        if failure is not None:
            raise ProviderError(f"{module} {failure}")
        if code != 0:
            raise ProviderError(f"{module} exited with status {code} ({stderr_size} stderr bytes)")
        if not output:
            raise ProviderError(f"{module} returned empty stdout")
        return bytes(output)
    except TimeoutError as exc:
        raise ProviderError(f"{module} timed out") from exc
    finally:
        with anyio.CancelScope(shield=True):
            try:
                if process.returncode is None:
                    with suppress(ProcessLookupError):
                        process.kill()
            finally:
                # AnyIO closes the pipes before waiting for the child.
                await process.aclose()


def decode_worker_report[T: BaseModel](model: type[T], output: bytes, worker: str) -> T:
    """Validate a worker response without exposing arbitrary payloads in diagnostics."""
    try:
        return model.model_validate_json(output)
    except ValidationError as exc:
        raise ProviderError(
            f"{worker} returned an invalid JSON report ({exc.error_count()} validation errors)"
        ) from None
