from pathlib import Path

import pytest

from resourcera.cgroups import (
    CgroupLimit,
    _container_id,
    _cpu_limit,
    _cpu_quota_domains,
    _cpu_stats,
    _find_mounts,
    _memory_limit,
    _Mount,
    container_id_from_cgroup,
    read_cgroup,
)
from resourcera.models import LimitState

HEX = "0123456789abcdef" * 4
OTHER_HEX = "fedcba9876543210" * 4


@pytest.mark.parametrize(
    "path",
    [
        f"/system.slice/docker-{HEX}.scope",
        f"/docker/{HEX}",
        f"/docker/{HEX}/nested-child",
        f"/system.slice/cri-containerd-{HEX}.scope",
        f"/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod1a2b.slice/cri-containerd-{HEX}.scope",
        f"/kubepods/besteffort/pod5f3c9a1e-1111-2222-3333-444455556666/{HEX}",
        f"/kubepods.slice/kubepods-pod1a2b.slice/crio-{HEX}.scope",
        f"/machine.slice/libpod-{HEX}.scope/container",
    ],
)
def test_recognized_runtime_paths_yield_container_id(path: str) -> None:
    assert container_id_from_cgroup(path) == HEX


@pytest.mark.parametrize(
    "path",
    [
        "/",
        "/tenant/job",
        "/system.slice/nginx.service",
        "/system.slice",
        "/user.slice/user-1000.slice/session-3.scope",
        "/user.slice/user-1000.slice/user@1000.service/app.slice/vscode.scope",
        "/init.scope",
        "/system.slice/containerd.service",
        "/system.slice/docker.service",
        f"/user.slice/{HEX}",
        f"/pod123/{HEX}",
        f"/kubepods/burstable/{HEX}",
        "/docker/not-a-container-id",
        "/system.slice/docker-abc123.scope",
        f"/system.slice/docker-{HEX.upper()}.scope",
        f"/system.slice/crio-conmon-{HEX}.scope",
        f"/default/{HEX}",
        "",
    ],
)
def test_non_container_and_ambiguous_paths_have_no_container_id(path: str) -> None:
    assert container_id_from_cgroup(path) is None


def test_conflicting_hierarchies_do_not_produce_an_identity() -> None:
    assert _container_id({"cpu": f"/docker/{HEX}", "memory": f"/docker/{HEX}"}) == HEX
    assert _container_id({"cpu": f"/docker/{HEX}", "name=systemd": "/"}) == HEX
    assert _container_id({"cpu": f"/docker/{HEX}", "memory": f"/docker/{OTHER_HEX}"}) is None
    assert _container_id({}) is None


def _fake_proc(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cgroup: str | None, mountinfo: str
) -> None:
    proc = tmp_path / "proc"
    proc.mkdir()
    if cgroup is not None:
        (proc / "cgroup").write_text(cgroup, encoding="utf-8")
    (proc / "mountinfo").write_text(mountinfo, encoding="utf-8")

    def path(value: str) -> Path:
        prefix = "/proc/self/"
        return proc / value.removeprefix(prefix) if value.startswith(prefix) else Path(value)

    monkeypatch.setattr("resourcera.cgroups.sys.platform", "linux")
    monkeypatch.setattr("resourcera.cgroups.Path", path)


@pytest.mark.parametrize(
    ("group", "expected_id"),
    [
        ("/system.slice/nginx.service", None),
        ("/user.slice", None),
        (f"/system.slice/docker-{HEX}.scope", HEX),
        ("/", None),
    ],
)
def test_read_cgroup_keeps_cgroup_path_separate_from_container_id(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, group: str, expected_id: str | None
) -> None:
    root = tmp_path / "fs"
    leaf = root.joinpath(*group.strip("/").split("/")) if group != "/" else root
    leaf.mkdir(parents=True, exist_ok=True)
    (leaf / "cpu.max").write_text("max 100000", encoding="utf-8")
    (leaf / "memory.max").write_text("max", encoding="utf-8")
    (leaf / "memory.current").write_text("1", encoding="utf-8")
    _fake_proc(monkeypatch, tmp_path, f"0::{group}\n", f"1 0 0:1 / {root} rw - cgroup2 cgroup rw")
    result = read_cgroup()
    assert result.cgroup_path == group
    assert result.container_id == expected_id


def test_read_cgroup_without_cgroup_file_reports_unknown(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _fake_proc(monkeypatch, tmp_path, None, "")
    result = read_cgroup()
    assert result.cpu.state is LimitState.UNKNOWN
    assert (result.container_id, result.cgroup_path) == (None, None)


@pytest.mark.parametrize("cgroup", ["garbage\n", "0::relative/path\n", "1:cpu\n"])
def test_read_cgroup_malformed_or_unsupported_layout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, cgroup: str
) -> None:
    _fake_proc(monkeypatch, tmp_path, cgroup, "1 0 0:1 / /sys/fs/cgroup rw - tmpfs tmpfs rw")
    result = read_cgroup()
    assert result.cpu.state is LimitState.UNKNOWN
    assert result.memory.state is LimitState.UNKNOWN
    assert (result.container_id, result.cgroup_path) == (None, None)


def test_v1_cgroup_path_uses_memory_hierarchy(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cpu_root, memory_root = tmp_path / "cpu", tmp_path / "memory"
    for root in (cpu_root, memory_root):
        (root / "docker" / HEX).mkdir(parents=True)
    _fake_proc(
        monkeypatch,
        tmp_path,
        f"4:memory:/docker/{HEX}\n3:cpu,cpuacct:/docker/{HEX}\n1:name=systemd:/\n",
        f"1 0 0:1 / {cpu_root} rw - cgroup cgroup rw,cpu,cpuacct\n"
        f"2 0 0:2 / {memory_root} rw - cgroup cgroup rw,memory",
    )
    result = read_cgroup()
    assert result.cgroup_path == f"/docker/{HEX}"
    assert result.container_id == HEX


def test_v2_hierarchy_uses_the_most_restrictive_ancestor(tmp_path: Path) -> None:
    child = tmp_path / "child"
    child.mkdir()
    (tmp_path / "cpu.max").write_text("400000 100000", encoding="utf-8")
    (child / "cpu.max").write_text("150000 100000", encoding="utf-8")
    (tmp_path / "memory.max").write_text("1000", encoding="utf-8")
    (tmp_path / "memory.current").write_text("700", encoding="utf-8")
    (child / "memory.max").write_text("800", encoding="utf-8")
    (child / "memory.current").write_text("200", encoding="utf-8")
    (child / "cpu.stat").write_text("usage_usec 2500000\nthrottled_usec 500000\n", encoding="utf-8")
    mount = _Mount(tmp_path, child)

    cpu = _cpu_limit(mount, 2)
    memory, available, usage = _memory_limit(mount, 2)
    assert (cpu.state, cpu.value) == (LimitState.FINITE, 1.5)
    assert (memory.state, memory.value, available, usage) == (LimitState.FINITE, 800, 300, 200)
    assert _cpu_stats(mount, 2) == (2.5, 0.5, None)


def test_unknown_limit_is_not_treated_as_unlimited(tmp_path: Path) -> None:
    mount = _Mount(tmp_path, tmp_path)
    assert _cpu_limit(mount, 2).state is LimitState.UNKNOWN
    assert _memory_limit(mount, 2)[0].state is LimitState.UNKNOWN
    (tmp_path / "cpu.max").write_text("max 100000", encoding="utf-8")
    (tmp_path / "memory.max").write_text("max", encoding="utf-8")
    (tmp_path / "memory.current").write_text("42", encoding="utf-8")
    assert _cpu_limit(mount, 2).state is LimitState.UNLIMITED
    assert _memory_limit(mount, 2)[0].state is LimitState.UNLIMITED


def test_real_v2_root_without_limit_files_is_unlimited(tmp_path: Path) -> None:
    (tmp_path / "cgroup.controllers").write_text("cpu memory", encoding="utf-8")
    assert _cpu_limit(_Mount(tmp_path, tmp_path), 2).state is LimitState.UNLIMITED
    assert _memory_limit(_Mount(tmp_path, tmp_path), 2) == (
        CgroupLimit(LimitState.UNLIMITED),
        None,
        None,
    )

    child = tmp_path / "runner"
    child.mkdir()
    (child / "cgroup.type").write_text("domain", encoding="utf-8")
    (child / "cpu.max").write_text("200000 100000", encoding="utf-8")
    (child / "memory.max").write_text("1000", encoding="utf-8")
    (child / "memory.current").write_text("400", encoding="utf-8")
    mount = _Mount(tmp_path, child)
    assert _cpu_limit(mount, 2) == CgroupLimit(LimitState.FINITE, 2.0)
    assert _memory_limit(mount, 2) == (CgroupLimit(LimitState.FINITE, 1000), 600, 400)


def test_v1_unlimited_sentinel_and_finite_quota(tmp_path: Path) -> None:
    mount = _Mount(tmp_path, tmp_path)
    (tmp_path / "cpu.cfs_quota_us").write_text("50000", encoding="utf-8")
    (tmp_path / "cpu.cfs_period_us").write_text("100000", encoding="utf-8")
    (tmp_path / "memory.limit_in_bytes").write_text(str(1 << 62), encoding="utf-8")
    (tmp_path / "memory.usage_in_bytes").write_text("123", encoding="utf-8")
    assert _cpu_limit(mount, 1).value == 0.5
    limit, available, usage = _memory_limit(mount, 1)
    assert (limit.state, available, usage) == (LimitState.UNLIMITED, None, 123)


def test_mount_root_maps_to_nested_group(tmp_path: Path) -> None:
    mountinfo = f"1 0 0:1 /tenant {tmp_path} rw - cgroup2 cgroup rw"
    cpu, memory, version = _find_mounts("0::/tenant/job\n", mountinfo)
    assert version == 2
    assert cpu == memory == _Mount(tmp_path, tmp_path / "job")


def test_unrelated_cgroup2_mount_does_not_hide_matching_mount(tmp_path: Path) -> None:
    unrelated = tmp_path / "unrelated"
    matching = tmp_path / "matching"
    mountinfo = (
        f"1 0 0:1 /other {unrelated} rw - cgroup2 cgroup rw\n"
        f"2 0 0:2 /tenant {matching} rw - cgroup2 cgroup rw"
    )
    cpu, memory, version = _find_mounts("0::/tenant/job\n", mountinfo)
    assert version == 2
    assert cpu == memory == _Mount(matching, matching / "job")


def test_unrelated_v1_mount_does_not_replace_matching_controller(tmp_path: Path) -> None:
    cpu_dir = tmp_path / "cpu"
    memory_dir = tmp_path / "memory"
    mountinfo = (
        f"1 0 0:1 /tenant {cpu_dir} rw - cgroup cgroup rw,cpu,cpuacct\n"
        f"2 0 0:2 /tenant {memory_dir} rw - cgroup cgroup rw,memory\n"
        f"3 0 0:3 /other {tmp_path / 'other'} rw - cgroup cgroup rw,cpu,memory"
    )
    cpu, memory, version = _find_mounts(
        "2:cpu,cpuacct:/tenant/job\n3:memory:/tenant/job\n", mountinfo
    )
    assert version == 1
    assert cpu == _Mount(cpu_dir, cpu_dir / "job")
    assert memory == _Mount(memory_dir, memory_dir / "job")


def test_cpu_quota_reads_ancestor_consumption_including_siblings(tmp_path: Path) -> None:
    child = tmp_path / "child"
    child.mkdir()
    (tmp_path / "cpu.max").write_text("200000 100000", encoding="utf-8")
    (tmp_path / "cpu.stat").write_text("usage_usec 20000000\n", encoding="utf-8")
    (child / "cpu.max").write_text("400000 100000", encoding="utf-8")
    (child / "cpu.stat").write_text("usage_usec 10000000\n", encoding="utf-8")
    quota, domains = _cpu_quota_domains(_Mount(tmp_path, child), 2)
    assert quota.value == 2
    assert [(item.quota_cores, item.usage_seconds) for item in domains] == [(4, 10), (2, 20)]
