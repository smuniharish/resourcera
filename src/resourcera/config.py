"""Validated configuration for resource monitoring and admission."""

from __future__ import annotations

from pathlib import Path
from typing import Annotated, Self

from pydantic import ConfigDict, Field, field_validator
from pydantic.json_schema import SkipJsonSchema
from refresh_engine import StateStore

from resourcera.models import Scope, _InputModel


class ResourceConfig(_InputModel):
    """Configuration is explicit and does not read process environment variables."""

    model_config = ConfigDict(
        frozen=True, extra="forbid", allow_inf_nan=False, arbitrary_types_allowed=True
    )

    scope: Scope = Scope.MACHINE
    # Minimums keep sampling deltas above OS timer/tick resolution (about 10-16 ms)
    # and the 60 overhead buckets at least 1/60 s wide; see configuration docs.
    cpu_memory_interval_seconds: float = Field(default=2.0, ge=0.05, strict=True)
    disk_network_interval_seconds: float = Field(default=10.0, ge=0.05, strict=True)
    sample_process_connections: bool = Field(default=False, strict=True)
    inventory_interval_seconds: float = Field(default=300.0, ge=1, strict=True)
    provider_timeout_seconds: float = Field(default=5.0, gt=0, strict=True)
    provider_stdout_limit_bytes: int = Field(
        default=1024 * 1024, gt=0, le=16 * 1024 * 1024, strict=True
    )
    provider_stderr_limit_bytes: int = Field(default=64 * 1024, gt=0, le=1024 * 1024, strict=True)
    cpu_budget_fraction: float = Field(default=0.01, gt=0, le=1, strict=True)
    cpu_budget_window_seconds: float = Field(default=60.0, ge=1, strict=True)
    managed_state_budget_bytes: int = Field(default=16 * 1024 * 1024, gt=0, strict=True)
    safety_margin: float = Field(default=0.1, ge=0, lt=1, strict=True)
    disk_read_capacity_bytes_per_second: float | None = Field(default=None, gt=0, strict=True)
    disk_write_capacity_bytes_per_second: float | None = Field(default=None, gt=0, strict=True)
    network_capacity_bytes_per_second: float | None = Field(default=None, gt=0, strict=True)
    # Counts are strict: booleans, floats and numeric strings are rejected, not coerced.
    max_provider_concurrency: int = Field(default=1, ge=1, strict=True)
    max_concurrency: int = Field(default=64, ge=1, strict=True)
    max_waiters: int = Field(default=128, ge=1, strict=True)
    admission_max_bypass: int = Field(default=8, ge=0, strict=True)
    admission_wait_timeout_seconds: float | None = Field(default=5.0, gt=0, strict=True)
    admission_heartbeat_interval_seconds: float | None = Field(
        default=2.0, ge=0.05, le=3600, strict=True
    )
    concurrency_wait_timeout_seconds: float | None = Field(default=None, gt=0, strict=True)
    concurrency_adjustment_interval_seconds: float = Field(default=2.0, ge=0.01, strict=True)
    concurrency_increase_step: int = Field(default=1, ge=1, strict=True)
    concurrency_history_size: int = Field(default=32, ge=1, le=1024, strict=True)
    lease_duration_seconds: float = Field(default=30.0, ge=0.3, strict=True)
    coordination_database: Path | None = None
    # SQLite accepts a signed C int in milliseconds.
    sqlite_busy_timeout_seconds: float = Field(default=5.0, ge=0, le=2_147_483, strict=True)
    accelerator_providers: tuple[Annotated[str, Field(strict=True)], ...] = Field(
        default=(), max_length=8
    )
    inventory_store: SkipJsonSchema[StateStore] | None = Field(
        default=None, exclude=True, repr=False
    )

    def __deepcopy__(self, memo: dict[int, object] | None = None) -> Self:
        """Keep the caller-owned inventory store by reference when copying settings."""
        memo = {} if memo is None else memo
        if self.inventory_store is not None:
            memo[id(self.inventory_store)] = self.inventory_store
        return super().__deepcopy__(memo)

    @field_validator("scope", mode="before")
    @classmethod
    def validate_scope_type(cls, value: object) -> object:
        """Accept scope names or Scope values without coercing other types."""
        if not isinstance(value, str):
            raise ValueError("scope must be a string or Scope")
        return value

    @field_validator("coordination_database")
    @classmethod
    def validate_coordination_database(cls, path: Path | None) -> Path | None:
        """Require an explicit local file, not SQLite's private memory database."""
        if path is not None and (str(path) == ":memory:" or not path.is_absolute()):
            raise ValueError("coordination_database must be an absolute local file path")
        return path

    @field_validator("accelerator_providers")
    @classmethod
    def validate_provider_paths(cls, paths: tuple[str, ...]) -> tuple[str, ...]:
        """Require importable module:callable names rather than executable paths."""
        for path in paths:
            parts = path.split(":")
            if (
                len(parts) != 2
                or not all(part.isidentifier() for part in parts[0].split("."))
                or not parts[1].isidentifier()
            ):
                raise ValueError(f"invalid accelerator provider: {path!r}")
        return paths
