import re
import subprocess
import sys
from pathlib import Path
from textwrap import indent

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.examples
@pytest.mark.parametrize("example", sorted((ROOT / "examples").glob("*.py")), ids=lambda p: p.stem)
def test_executable_examples(example: Path) -> None:
    result = subprocess.run(
        [sys.executable, str(example)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, f"{example.name}\n{result.stdout}\n{result.stderr}"
    assert result.stdout.strip(), example.name
    if example.name == "custom_provider.py":
        assert any(
            message in result.stdout
            for message in (
                "Provider: Linux accelerator class example",
                "Provider: examples.custom_provider:discover",
                "The custom provider status is unavailable",
            )
        ), result.stdout


@pytest.mark.examples
@pytest.mark.parametrize("name", ["adaptive_asyncio.py", "bounded_producer.py"])
def test_examples_finish_when_admission_is_unavailable(name: str) -> None:
    source = """
import runpy
import sys
from resourcera import AdmissionReasonCode
from resourcera.admission import AdmissionCoordinator

async def unavailable(self, requirements, *args):
    return await self._rejected(
        requirements, "Unavailable for this test", AdmissionReasonCode.RESOURCE_CAPACITY
    ), None

AdmissionCoordinator._attempt = unavailable
runpy.run_path(sys.argv[1], run_name="__main__")
"""
    result = subprocess.run(
        [sys.executable, "-c", source, str(ROOT / "examples" / name)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, f"{result.stdout}\n{result.stderr}"
    assert "rejected" in result.stdout.lower(), result.stdout
    assert "ExceptionGroup" not in result.stderr, result.stderr


@pytest.mark.examples
@pytest.mark.parametrize(
    "document",
    [
        ROOT / "README.md",
        ROOT / "docs" / "index.md",
        ROOT / "docs" / "getting-started" / "quickstart.md",
        ROOT / "skills" / "resourcera" / "SKILL.md",
    ],
)
def test_documented_quickstart(document: Path) -> None:
    source = document.read_text(encoding="utf-8")
    snippets = re.findall(r"```python\n(.*?)\n```", source, flags=re.DOTALL)
    assert snippets, f"No Python quickstart found in {document}"
    result = subprocess.run(
        [sys.executable, "-c", snippets[0]],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, f"{document}\n{result.stdout}\n{result.stderr}"
    assert result.stdout.strip()


@pytest.mark.examples
@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_migration_guide_examples(backend: str) -> None:
    source = (ROOT / "docs" / "getting-started" / "migration.md").read_text(encoding="utf-8")
    snippets = re.findall(r"```python\n(.*?)\n```", source, flags=re.DOTALL)
    assert len(snippets) == 3
    script = f"""
import sys
from concurrent.futures import ThreadPoolExecutor
import anyio

{snippets[0]}

# Keep the example's syntax but use a demand suitable for small CI runners.
requirements = WorkloadRequirements(memory="1MiB")
manager = ResourceManager(config.model_copy(update={{"cpu_budget_fraction": 1}}))
argument = "migration"
executor = ThreadPoolExecutor(max_workers=1)

async def execute_workload():
    pass

def blocking_function(value):
    return value

async def main():
    async with manager:
        await manager.capacity(CapacityRequest(requirements=requirements))
{indent(snippets[1], "        ")}
{indent(snippets[2], "        ")}
        assert result == argument

try:
    anyio.run(main, backend=sys.argv[1])
finally:
    executor.shutdown()
print("Migration examples passed")
"""
    result = subprocess.run(
        [sys.executable, "-c", script, backend],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, f"{backend}\n{result.stdout}\n{result.stderr}"
    assert "Migration examples passed" in result.stdout
