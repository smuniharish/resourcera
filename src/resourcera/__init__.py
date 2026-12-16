"""Resource intelligence and adaptive capacity for Python applications."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from resourcera.accelerators import DeviceReading, ProviderReport
    from resourcera.concurrency import ConcurrencyController, ConcurrencySlot
    from resourcera.config import ResourceConfig
    from resourcera.exceptions import (
        AdmissionRejectedError,
        ManagerStateError,
        OverheadBudgetError,
        ProviderError,
        ReservationError,
        ResourceError,
        UnsupportedScopeError,
    )
    from resourcera.manager import ResourceManager
    from resourcera.models import (
        AcceleratorDevice,
        AdmissionDecision,
        AdmissionReasonCode,
        AdmissionState,
        AdmissionWaiterState,
        CapacityResult,
        ConcurrencyAdjustment,
        ConcurrencyRecommendation,
        ConcurrencyState,
        DeviceStatus,
        Metric,
        MetricStatus,
        ProviderInfo,
        ResourceLease,
        ResourceSnapshot,
        Scope,
        WorkloadProfile,
        WorkloadRequirements,
    )
    from resourcera.remote import (
        RemoteAdjustment,
        RemoteConcurrencyController,
        RemoteConcurrencyRejectedError,
        RemoteConcurrencyState,
        RemoteSlot,
    )
    from resourcera.requests import (
        AdaptiveConcurrencyRequest,
        AdmissionRequest,
        CapacityFeedback,
        CapacityRequest,
        ConcurrencyRecommendationRequest,
        FailureFeedback,
        FailureKind,
        LeaseReferenceRequest,
        OverloadFeedback,
        RemoteConcurrencyConfig,
        RemoteOverloadFeedback,
        RemoteOverloadReason,
        RemoteOverloadStatus,
        RemoteSuccessFeedback,
        ReservationRequest,
        SyncCall,
    )

_EXPORTS = {
    "AcceleratorDevice": "models",
    "AdaptiveConcurrencyRequest": "requests",
    "AdmissionDecision": "models",
    "AdmissionReasonCode": "models",
    "AdmissionRequest": "requests",
    "AdmissionState": "models",
    "AdmissionWaiterState": "models",
    "AdmissionRejectedError": "exceptions",
    "CapacityFeedback": "requests",
    "CapacityRequest": "requests",
    "CapacityResult": "models",
    "ConcurrencyAdjustment": "models",
    "ConcurrencyController": "concurrency",
    "ConcurrencyRecommendation": "models",
    "ConcurrencyRecommendationRequest": "requests",
    "ConcurrencySlot": "concurrency",
    "ConcurrencyState": "models",
    "DeviceReading": "accelerators",
    "DeviceStatus": "models",
    "FailureFeedback": "requests",
    "FailureKind": "requests",
    "LeaseReferenceRequest": "requests",
    "ManagerStateError": "exceptions",
    "Metric": "models",
    "MetricStatus": "models",
    "OverheadBudgetError": "exceptions",
    "OverloadFeedback": "requests",
    "ProviderError": "exceptions",
    "ProviderInfo": "models",
    "ProviderReport": "accelerators",
    "RemoteAdjustment": "remote",
    "RemoteConcurrencyConfig": "requests",
    "RemoteConcurrencyController": "remote",
    "RemoteConcurrencyRejectedError": "remote",
    "RemoteConcurrencyState": "remote",
    "RemoteOverloadFeedback": "requests",
    "RemoteOverloadReason": "requests",
    "RemoteOverloadStatus": "requests",
    "RemoteSuccessFeedback": "requests",
    "RemoteSlot": "remote",
    "ReservationError": "exceptions",
    "ReservationRequest": "requests",
    "ResourceConfig": "config",
    "ResourceError": "exceptions",
    "ResourceManager": "manager",
    "ResourceLease": "models",
    "ResourceSnapshot": "models",
    "Scope": "models",
    "SyncCall": "requests",
    "UnsupportedScopeError": "exceptions",
    "WorkloadProfile": "models",
    "WorkloadRequirements": "models",
}

__all__ = [
    "AcceleratorDevice",
    "AdaptiveConcurrencyRequest",
    "AdmissionDecision",
    "AdmissionReasonCode",
    "AdmissionRejectedError",
    "AdmissionRequest",
    "AdmissionState",
    "AdmissionWaiterState",
    "CapacityFeedback",
    "CapacityRequest",
    "CapacityResult",
    "ConcurrencyAdjustment",
    "ConcurrencyController",
    "ConcurrencyRecommendation",
    "ConcurrencyRecommendationRequest",
    "ConcurrencySlot",
    "ConcurrencyState",
    "DeviceReading",
    "DeviceStatus",
    "FailureFeedback",
    "FailureKind",
    "LeaseReferenceRequest",
    "ManagerStateError",
    "Metric",
    "MetricStatus",
    "OverheadBudgetError",
    "OverloadFeedback",
    "ProviderError",
    "ProviderInfo",
    "ProviderReport",
    "RemoteAdjustment",
    "RemoteConcurrencyConfig",
    "RemoteConcurrencyController",
    "RemoteConcurrencyRejectedError",
    "RemoteConcurrencyState",
    "RemoteOverloadFeedback",
    "RemoteOverloadReason",
    "RemoteOverloadStatus",
    "RemoteSlot",
    "RemoteSuccessFeedback",
    "ReservationError",
    "ReservationRequest",
    "ResourceConfig",
    "ResourceError",
    "ResourceLease",
    "ResourceManager",
    "ResourceSnapshot",
    "Scope",
    "SyncCall",
    "UnsupportedScopeError",
    "WorkloadProfile",
    "WorkloadRequirements",
    "__version__",
]


def __getattr__(name: str) -> object:
    """Load public symbols only when an application requests them."""
    if name == "__version__":
        from importlib.metadata import PackageNotFoundError, version

        try:
            value = version("resourcera")
        except PackageNotFoundError:
            value = "0.5.1"
    elif name in _EXPORTS:
        value = getattr(import_module(f"resourcera.{_EXPORTS[name]}"), name)
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
