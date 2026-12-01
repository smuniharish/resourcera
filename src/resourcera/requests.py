"""Validated inputs for resource admission and concurrency operations."""

from __future__ import annotations

import re
from collections.abc import Callable
from concurrent.futures import Executor
from dataclasses import dataclass
from enum import Enum
from typing import Annotated, Literal

from pydantic import Field, ValidationInfo, field_validator, model_validator
from pydantic.config import JsonDict
from pydantic.json_schema import SkipJsonSchema

from resourcera.models import WorkloadRequirements, _InputModel


class _Unset(Enum):
    TOKEN = 0


type _Timeout = (
    Annotated[float, Field(gt=0, strict=True)] | SkipJsonSchema[Literal[_Unset.TOKEN]] | None
)


def _timeout_schema(schema: JsonDict) -> None:
    schema.pop("default", None)


class _AdmissionInput(_InputModel):
    requirements: WorkloadRequirements
    wait: bool = Field(default=False, strict=True)
    wait_timeout_seconds: _Timeout = Field(
        default=_Unset.TOKEN,
        exclude_if=lambda value: value is _Unset.TOKEN,
        json_schema_extra=_timeout_schema,
    )


class AdmissionRequest(_AdmissionInput):
    """Request a resource-aware admission context.

    An omitted timeout uses the manager configuration; ``None`` waits indefinitely.
    """


class ReservationRequest(_AdmissionInput):
    """Request an owned logical lease with optional renewal."""

    lease_id: Annotated[str, Field(strict=True)] | None = None
    auto_renew: bool = Field(default=True, strict=True)

    @field_validator("lease_id")
    @classmethod
    def validate_lease_id(cls, value: str | None) -> str | None:
        """Require a bounded, portable reservation identifier."""
        if value is not None and re.fullmatch(r"[A-Za-z0-9._-]{1,128}", value) is None:
            raise ValueError("lease_id must contain 1-128 ASCII letters, digits, '.', '_' or '-'")
        return value


class _ConcurrencyInput(_InputModel):
    requirements: WorkloadRequirements
    min_concurrency: int = Field(default=1, ge=1, strict=True)
    max_concurrency: int | None = Field(default=None, ge=1, strict=True)

    @field_validator("min_concurrency", "max_concurrency", mode="before")
    @classmethod
    def validate_count_type(cls, value: object) -> object:
        """Reject booleans and non-integer bounds without coercion."""
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            raise TypeError("concurrency bounds must be integers")
        if isinstance(value, int) and value < 1:
            raise ValueError("invalid concurrency bounds")
        return value

    @model_validator(mode="after")
    def validate_bounds(self) -> _ConcurrencyInput:
        """Keep the maximum above the minimum when explicitly supplied."""
        if self.max_concurrency is not None and self.min_concurrency > self.max_concurrency:
            raise ValueError("invalid concurrency bounds")
        return self


class ConcurrencyRecommendationRequest(_ConcurrencyInput):
    """Request a bounded recommendation for one workload."""


class AdaptiveConcurrencyRequest(_ConcurrencyInput):
    """Configure one adaptive controller and its independent wait deadlines."""

    max_waiters: int | None = Field(default=None, ge=1, strict=True)
    permit_timeout_seconds: _Timeout = Field(
        default=_Unset.TOKEN,
        exclude_if=lambda value: value is _Unset.TOKEN,
        json_schema_extra=_timeout_schema,
    )
    admission_timeout_seconds: _Timeout = Field(
        default=_Unset.TOKEN,
        exclude_if=lambda value: value is _Unset.TOKEN,
        json_schema_extra=_timeout_schema,
    )

    @field_validator("max_waiters", mode="before")
    @classmethod
    def validate_waiter_type(cls, value: object) -> object:
        """Reject non-integer waiter limits without coercion."""
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            raise TypeError("max_waiters must be an integer")
        return value


class RemoteConcurrencyConfig(_InputModel):
    """Configure one process-local endpoint concurrency controller."""

    key: str = Field(strict=True, min_length=1)
    min_concurrency: int = Field(default=1, ge=1, strict=True)
    initial_concurrency: int = Field(default=1, ge=1, strict=True)
    max_concurrency: int = Field(default=32, ge=1, strict=True)
    max_waiters: int = Field(default=128, ge=1, strict=True)
    wait_timeout_seconds: Annotated[float, Field(gt=0, strict=True)] | None = None
    observation_window_seconds: float = Field(default=1.0, gt=0, strict=True)
    cooldown_seconds: float = Field(default=1.0, gt=0, strict=True)
    minimum_samples: int = Field(default=4, ge=2, strict=True)
    history_size: int = Field(default=32, ge=1, le=1024, strict=True)
    max_samples: int = Field(default=256, ge=2, le=4096, strict=True)
    sample_max_age_seconds: Annotated[float, Field(gt=0, strict=True)] | None = None

    @field_validator("key")
    @classmethod
    def validate_key(cls, value: str) -> str:
        """Reject blank endpoint identifiers."""
        if not value.strip():
            raise ValueError("key must not be empty")
        return value

    @field_validator(
        "min_concurrency",
        "initial_concurrency",
        "max_concurrency",
        "max_waiters",
        "minimum_samples",
        "history_size",
        "max_samples",
        mode="before",
    )
    @classmethod
    def validate_count_type(cls, value: object, info: ValidationInfo) -> object:
        """Reject booleans and non-integer limits without coercion."""
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError(f"{info.field_name} must be an integer")
        return value

    @model_validator(mode="after")
    def validate_limits(self) -> RemoteConcurrencyConfig:
        """Validate relationships between controller limits."""
        if not self.min_concurrency <= self.initial_concurrency <= self.max_concurrency:
            raise ValueError("require min_concurrency <= initial_concurrency <= max_concurrency")
        if self.minimum_samples > self.max_samples:
            raise ValueError("max_samples must be at least minimum_samples")
        if (
            self.sample_max_age_seconds is not None
            and self.sample_max_age_seconds < self.observation_window_seconds
        ):
            raise ValueError("sample_max_age_seconds must be at least observation_window_seconds")
        return self


class RemoteSuccessFeedback(_InputModel):
    """Successful remote request timings, in seconds."""

    latency_seconds: float = Field(ge=0, strict=True)
    remote_queue_wait_seconds: Annotated[float, Field(ge=0, strict=True)] | None = None


class RemoteOverloadFeedback(_InputModel):
    """Explicit congestion feedback, optionally including an HTTP Retry-After value."""

    status_code: Literal[429, 503] | None = None
    reason: Literal["overload", "timeout", "connection_failure", "network_failure"] = "overload"
    retry_after: Annotated[str, Field(strict=True)] | None = None

    @field_validator("status_code", mode="before")
    @classmethod
    def validate_status_code_type(cls, value: object) -> object:
        """Do not coerce floats or booleans into HTTP status codes."""
        if value is not None and (isinstance(value, bool) or not isinstance(value, int)):
            raise ValueError("status_code must be an integer")
        return value


@dataclass(frozen=True, slots=True)
class SyncCall[T]:
    """A callable submitted to an application-owned executor inside a controller slot."""

    executor: Executor
    function: Callable[..., T]
    args: tuple[object, ...] = ()

    def __post_init__(self) -> None:
        """Validate the runtime objects without copying application arguments."""
        if not isinstance(self.executor, Executor):
            raise TypeError("executor must be a concurrent.futures.Executor")
        if not callable(self.function):
            raise TypeError("function must be callable")
        if not isinstance(self.args, tuple):
            raise TypeError("args must be a tuple")
