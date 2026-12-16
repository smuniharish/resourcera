# Security Policy

## Reporting a vulnerability

Please report suspected vulnerabilities privately to samamuniharish@gmail.com.
Include the affected version, reproduction steps, and potential impact. Do not
include credentials or sensitive production data. Allow time for assessment and
coordinated disclosure before publishing details.

Resource observations may reveal machine and process information. Applications
are responsible for restricting access to snapshots and stored reservation data.

Custom providers are trusted executable code. A separate, terminable worker
contains ordinary failures and bounds the time and output consumed by a probe,
but it inherits the application's privileges and environment. It is not a
sandbox and does not restrict host-resource access or bound the worker's own
CPU or memory. Use OS or container isolation for stronger restrictions.
