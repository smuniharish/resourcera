# Custom accelerator providers

Set `accelerator_providers` to importable `module:callable` paths. The callable
returns a `ProviderReport` (or an awaitable producing one) containing a
`ProviderInfo` and bounded `DeviceReading` records. It runs in a separate,
terminable Python process, so the module must be importable there. Use only
trusted provider code: the process inherits the application's permissions and
environment. Process separation contains crashes and lets RESOURCERA time out
and terminate the direct worker. It is not an OS sandbox, does not impose
worker CPU or memory quotas, and does not supervise subprocesses spawned by a
provider. Use external OS or container restrictions when stronger isolation is
required.

The worker's stdout is reserved for a single UTF-8 JSON report. Python `print()`
output during provider import and invocation is redirected to stderr; send
diagnostics to stderr explicitly and do not write directly to file descriptor
1 (including through native libraries). Both streams have separate byte
limits. Malformed reports, nonzero exits, timeouts, and output-limit violations
are reported as provider errors. Raw stderr and invalid report contents are
not copied into exceptions or telemetry; exit diagnostics include the status
and number of stderr bytes.

Use stable IDs and UUIDs, accurate device statuses, and explicit metric statuses.
Do not install packages, change drivers, or report unknown data as zero. A provider
must document its OS, vendor, visibility, supported metrics, and limitations.
Provider errors and timeouts are reported independently; other providers continue.

The executable [custom provider example](../examples/index.md) inspects the Linux
accelerator class when available and reports no detailed telemetry.
