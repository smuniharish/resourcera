"""Verify required wheel and source-distribution contents and metadata."""

from __future__ import annotations

import argparse
import glob
import importlib.metadata
import importlib.resources
import importlib.util
import subprocess
import sys
import tarfile
import tomllib
import zipfile
from email.message import Message
from email.parser import HeaderParser
from importlib.metadata import PackageMetadata
from pathlib import Path

PYPROJECT = Path(__file__).resolve().parents[1] / "pyproject.toml"


def _distribution_path(pattern: str) -> Path:
    matches = glob.glob(pattern)
    if len(matches) != 1:
        raise argparse.ArgumentTypeError(f"{pattern!r} must match exactly one distribution")
    return Path(matches[0])


def metadata_errors(metadata: Message | PackageMetadata, label: str) -> list[str]:
    """Compare core metadata with the canonical project table in pyproject.toml."""
    project = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]
    expected = {
        "Name": project["name"],
        "Version": project["version"],
        "Requires-Python": project["requires-python"],
        "License-Expression": project["license"],
    }
    errors = [
        f"{label} {key} is {metadata.get(key)!r}, expected {value!r}"
        for key, value in expected.items()
        if metadata.get(key) != value
    ]
    author_field = metadata.get("Author-email", "")
    for author in project["authors"]:
        if f"<{author['email']}>" not in author_field or author["name"] not in author_field:
            errors.append(f"{label} Author-email is {author_field!r}, expected {author}")
    return errors


def check_installed() -> None:
    """Validate the resourcera distribution installed in the running interpreter."""
    import resourcera

    errors = metadata_errors(importlib.metadata.metadata("resourcera"), "installed")
    project = tomllib.loads(PYPROJECT.read_text(encoding="utf-8"))["project"]
    if resourcera.__version__ != project["version"]:
        errors.append(f"resourcera.__version__ is {resourcera.__version__!r}")
    location = Path(resourcera.__file__).resolve()
    if location.is_relative_to(PYPROJECT.parent):
        errors.append(f"resourcera was imported from the source checkout: {location}")
    if not importlib.resources.files("resourcera").joinpath("py.typed").is_file():
        errors.append("installed package is missing py.typed")
    missing = [name for name in resourcera.__all__ if not hasattr(resourcera, name)]
    if missing:
        errors.append(f"public names are not importable: {missing}")
    resourcera.ResourceManager()
    if importlib.util.find_spec("pynvml") is not None:
        errors.append("optional NVIDIA SDK pynvml is installed in a core-only environment")
    requirements = importlib.metadata.requires("resourcera") or []
    mandatory_sdk = [item for item in requirements if "nvidia" in item and "extra ==" not in item]
    if mandatory_sdk:
        errors.append(f"optional vendor SDKs are mandatory dependencies: {mandatory_sdk}")
    pip_check = subprocess.run(
        [sys.executable, "-m", "pip", "check"], capture_output=True, text=True, check=False
    )
    if pip_check.returncode != 0:
        errors.append(f"pip check failed: {pip_check.stdout}{pip_check.stderr}")
    if errors:
        raise SystemExit("Installed distribution errors: " + "; ".join(errors))
    print(f"Validated installed resourcera {resourcera.__version__} at {location.parent}.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--installed",
        action="store_true",
        help="validate the distribution installed in this interpreter instead of archives",
    )
    parser.add_argument("wheel", type=_distribution_path, nargs="?")
    parser.add_argument("sdist", type=_distribution_path, nargs="?")
    args = parser.parse_args()
    if args.installed:
        if args.wheel or args.sdist:
            parser.error("--installed does not accept distribution paths")
        check_installed()
        return
    if args.wheel is None or args.sdist is None:
        parser.error("wheel and sdist paths are required")
    headers = HeaderParser()
    with zipfile.ZipFile(args.wheel) as archive:
        wheel = set(archive.namelist())
        [wheel_metadata] = [name for name in wheel if name.endswith(".dist-info/METADATA")]
        wheel_info = headers.parsestr(archive.read(wheel_metadata).decode("utf-8"))
    with tarfile.open(args.sdist, "r:gz") as archive:
        names = archive.getnames()
        source = {name.partition("/")[2] for name in names if "/" in name}
        [pkg_info] = [name for name in names if name.count("/") == 1 and name.endswith("/PKG-INFO")]
        member = archive.extractfile(pkg_info)
        assert member is not None
        sdist_info = headers.parsestr(member.read().decode("utf-8"))
    expected_wheel = {
        "resourcera/__init__.py",
        "resourcera/manager.py",
        "resourcera/requests.py",
        "resourcera/py.typed",
    }
    expected_source = {
        "pyproject.toml",
        "uv.lock",
        "src/resourcera/__init__.py",
        "docs/index.md",
        "docs/getting-started/migration.md",
        "docs/assets/logo.svg",
        "docs/stylesheets/extra.css",
        "docs/architecture/diagrams.md",
        "docs/assets/diagrams/manifest.json",
        "diagrams/overall-architecture.mmd",
        "examples/basic_snapshot.py",
        "examples/custom_provider.py",
        "tests/test_telemetry.py",
        "skills/resourcera/SKILL.md",
        "skills/resourcera/scripts/verify_setup.py",
        "skills/resourcera-provider/SKILL.md",
        "skills.sh.json",
        "scripts/check_site_links.py",
        "zensical.toml",
    }
    missing_wheel = sorted(expected_wheel - wheel)
    missing_source = sorted(expected_source - source)
    unexpected_node_files = sorted(
        name
        for name in wheel | source
        if name in {"package.json", "package-lock.json"} or name.startswith("node_modules/")
    )
    metadata = metadata_errors(wheel_info, "wheel") + metadata_errors(sdist_info, "sdist")
    if missing_wheel or missing_source or unexpected_node_files or metadata:
        raise SystemExit(
            f"Missing wheel files: {missing_wheel}; missing sdist files: {missing_source}; "
            f"unexpected Node files: {unexpected_node_files}; metadata errors: {metadata}"
        )
    print(
        f"Validated {len(wheel)} wheel entries, {len(source)} source entries "
        f"and metadata for {wheel_info['Name']} {wheel_info['Version']}."
    )


if __name__ == "__main__":
    main()
