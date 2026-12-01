# CPU, memory, and containers

CPU information comes from psutil and applicable OS interfaces: logical and
physical counts, per-core and aggregate utilization, affinity, frequency, process
CPU and threads, and load average where supported. Linux also exposes the number
of runnable kernel scheduling entities, including processes and threads. CPU
capacity is measured in estimated **CPU equivalents**, never as a fixed number
of free threads. When psutil does not expose CPU frequency, as on macOS, that
metric is `unsupported` and other sampling continues.

On Linux, cgroup v1/v2 quota and memory hierarchies are read from the current
process's mount namespace. CPU headroom intersects affinity and idle CPU with
every finite ancestor quota and its observed usage, including siblings. Memory
headroom is the minimum of host available memory and every finite cgroup ancestor's
remaining memory. Unreadable limits or counters remain unknown.

Memory metrics distinguish host available/used memory, process RSS, psutil's VMS,
USS, swap, and cgroup usage. VMS is virtual address size on Unix-like systems but
Windows `PagefileUsage` in psutil; it is not resident physical memory or a
portable total-address-space measure. Host availability already reflects existing
consumption; process RSS is not subtracted again. RSS, USS, host memory, cgroup
memory, and managed library state overlap and must not be added as independent
allocations.

## Cgroup and container identity

`snapshot.cgroup_path` is the process's cgroup path from `/proc/self/cgroup`,
relative to its cgroup namespace (for example `/system.slice/app.service`), or
`None` outside Linux or when it cannot be read. It is cgroup metadata, not a
container identity.

`snapshot.container_id` is set only when that path names a recognized container
runtime ID (a 64-hex ID):

- systemd scopes `docker-<id>.scope`, `cri-containerd-<id>.scope`,
  `crio-<id>.scope` and `libpod-<id>.scope` (Docker, containerd CRI, CRI-O,
  Podman, including under Kubernetes `kubepods` slices);
- Docker cgroupfs paths `/docker/<id>`;
- Kubernetes cgroupfs paths `/kubepods.../pod<uid>/<id>`.

It is `None` for systemd services, slices, user sessions, `init.scope`, other
cgroup names, unsupported layouts, unreadable files, and when hierarchies name
different IDs. Containers with a private cgroup namespace (common with cgroup v2)
usually see `/` and therefore report `None`; this is expected, not an error.

On Windows, swap metrics are initially unavailable because the psutil swap probe
can be expensive. The first probe waits at least one CPU-budget window and runs
on a slow sample; subsequent probes are also at least one window apart. Between
probes the last observation retains its original timestamp and may become stale.

Linux pressure stall information is included when available. NUMA node counts are
used in the slow internal inventory; detailed NUMA placement is not currently
exposed as a public metric.
