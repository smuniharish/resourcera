# Public API

The top-level `resourcera` package lazily exposes the manager, configuration,
models, provider contracts, and exceptions. `resourcera.__version__` reports the
installed distribution version.

## Manager

::: resourcera.manager.ResourceManager

## Configuration

::: resourcera.config.ResourceConfig

## Operation inputs

::: resourcera.requests.CapacityRequest

::: resourcera.requests.AdmissionRequest

::: resourcera.requests.ReservationRequest

::: resourcera.requests.LeaseReferenceRequest

::: resourcera.requests.ConcurrencyRecommendationRequest

::: resourcera.requests.AdaptiveConcurrencyRequest

::: resourcera.requests.OverloadFeedback

::: resourcera.requests.RemoteConcurrencyConfig

::: resourcera.requests.RemoteSuccessFeedback

::: resourcera.requests.RemoteOverloadFeedback

::: resourcera.requests.RemoteOverloadReason

::: resourcera.requests.RemoteOverloadStatus

::: resourcera.requests.FailureFeedback

::: resourcera.requests.FailureKind

::: resourcera.requests.CapacityFeedback

::: resourcera.requests.SyncCall

## Requirements, snapshots, and decisions

::: resourcera.models.WorkloadRequirements

::: resourcera.models.WorkloadProfile

::: resourcera.models.Scope

::: resourcera.models.ResourceSnapshot

::: resourcera.models.Metric

::: resourcera.models.MetricStatus

::: resourcera.models.AcceleratorDevice

::: resourcera.models.DeviceStatus

::: resourcera.models.CapacityResult

::: resourcera.models.AdmissionDecision

::: resourcera.models.AdmissionReasonCode

::: resourcera.models.AdmissionState
::: resourcera.models.AdmissionWaiterState

::: resourcera.models.ResourceLease

## Adaptive concurrency

::: resourcera.concurrency.ConcurrencyController

::: resourcera.concurrency.ConcurrencySlot

::: resourcera.models.ConcurrencyRecommendation

::: resourcera.models.ConcurrencyState

::: resourcera.models.ConcurrencyAdjustment

## Remote concurrency

::: resourcera.remote.RemoteConcurrencyController

::: resourcera.remote.RemoteSlot

::: resourcera.remote.RemoteConcurrencyState

::: resourcera.remote.RemoteAdjustment

::: resourcera.remote.RemoteConcurrencyRejectedError

## Provider contracts

::: resourcera.accelerators.DeviceReading

::: resourcera.accelerators.ProviderReport

::: resourcera.models.ProviderInfo

## Errors

::: resourcera.exceptions
