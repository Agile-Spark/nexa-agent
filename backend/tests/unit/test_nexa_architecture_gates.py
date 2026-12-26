import os
import shutil
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).parents[3]
BACKEND = ROOT / "backend"


def _sandbox(path: Path) -> Path:
    path.mkdir()
    shutil.copy2(BACKEND / "pyproject.toml", path / "pyproject.toml")
    shutil.copytree(BACKEND / "src", path / "src")
    return path


def _run(sandbox: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(sandbox / "src")
    env["PYTHONNOUSERSITE"] = "1"
    return subprocess.run(args, cwd=sandbox, env=env, text=True, capture_output=True, check=False)


def _probe(sandbox: Path, relative: str, source: str) -> Path:
    path = sandbox / "src" / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source)
    return path


def _assert_import_linter(sandbox: Path, succeeds: bool):
    executable = shutil.which("lint-imports")
    assert executable is not None
    result = _run(sandbox, executable)
    assert (result.returncode == 0) is succeeds, result.stdout + result.stderr


def test_architecture_negative_probes_are_isolated_and_executable(tmp_path):
    sandbox = _sandbox(tmp_path / "read")
    _probe(
        sandbox, "nexa/l3_scenarios/_probe.py", "from nexa.contracts.ports import connector_read\n"
    )
    _assert_import_linter(sandbox, True)

    probes = [
        (
            "l3_connector_write",
            "nexa/l3_scenarios/_probe.py",
            "from nexa.contracts.ports import connector_write\n",
            False,
        ),
        (
            "l3_commands",
            "nexa/l3_scenarios/_probe.py",
            "from nexa.l4_capabilities.biz import commands\n",
            False,
        ),
    ]
    for name, relative, source, expected in probes:
        isolated = _sandbox(tmp_path / name)
        _probe(isolated, relative, source)
        _assert_import_linter(isolated, expected)

    for layer in (
        "contracts",
        "l1_interface",
        "l2_application",
        "l3_scenarios",
        "l4_capabilities",
        "l5_model_gateway",
        "x1_governance",
        "x2_observability",
    ):
        for driver in ("psycopg", "litellm", "llama_index", "procrastinate"):
            isolated = _sandbox(tmp_path / f"{layer}_{driver}")
            target = _probe(isolated, f"nexa/{layer}/_driver_probe.py", f"import {driver}\n")
            result = _run(
                isolated,
                shutil.which("ruff"),
                "check",
                "--config",
                str(isolated / "pyproject.toml"),
                "--select",
                "TID251",
                target.relative_to(isolated).as_posix(),
            )
            assert result.returncode != 0, f"{layer} unexpectedly allowed {driver}"

    isolated = _sandbox(tmp_path / "l6_driver")
    target = _probe(isolated, "nexa/l6_adapters/_driver_probe.py", "import psycopg\n")
    result = _run(
        isolated,
        shutil.which("ruff"),
        "check",
        "--config",
        str(isolated / "pyproject.toml"),
        "--select",
        "TID251",
        target.relative_to(isolated).as_posix(),
    )
    assert result.returncode == 0, result.stdout + result.stderr

    reverse_probes = [
        ("l6_l2", "nexa/l6_adapters/_probe.py", "from nexa import l2_application\n", None),
        ("l6_l4", "nexa/l6_adapters/_probe.py", "from nexa import l4_capabilities\n", None),
        ("l6_composition", "nexa/l6_adapters/_probe.py", "from nexa import composition\n", None),
        (
            "x2_prompts",
            "nexa/x2_observability/evaluation/_probe.py",
            "from nexa.l3_scenarios.catalog.knowledge_qa import prompts\n",
            "nexa/l3_scenarios/catalog/knowledge_qa/prompts.py",
        ),
    ]
    for name, relative, source, extra in reverse_probes:
        isolated = _sandbox(tmp_path / name)
        if extra:
            _probe(isolated, extra, "VALUE = True\n")
        _probe(isolated, relative, source)
        _assert_import_linter(isolated, False)


def test_ci_workflow_has_required_structure():
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    triggers = workflow.get("on", workflow.get(True))
    assert set(triggers) >= {"push", "pull_request"}
    assert triggers["push"]["branches"] == ["main"]
    assert triggers["pull_request"]["branches"] == ["main"]

    jobs = workflow["jobs"]
    backend_steps = [step.get("run", "") for step in jobs["backend"]["steps"]]
    frontend_steps = [step.get("run", "") for step in jobs["frontend"]["steps"]]
    for command in (
        "uv sync",
        "uv run ruff check .",
        "uv run ruff format --check .",
        "uv run lint-imports",
        "uv run pytest",
    ):
        assert any(command in step for step in backend_steps), command
    for command in ("npm ci", "npm run lint", "npm run typecheck", "npm run build"):
        assert any(command in step for step in frontend_steps), command
