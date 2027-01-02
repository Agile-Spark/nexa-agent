import ast
import os
import shutil
import subprocess
import sys
from importlib.util import resolve_name
from pathlib import Path

import pytest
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


def _entrypoint_imports(path: Path, package: str) -> list[str]:
    unexpected = []
    for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = node.module or ""
            if node.level > 0:
                try:
                    base = resolve_name("." * node.level + base, package)
                except ImportError:
                    base = "<invalid-relative-import>"
            modules = [
                base if alias.name == "*" else f"{base}.{alias.name}" for alias in node.names
            ]
        else:
            continue
        for module in modules:
            if module.split(".", 1)[0] in sys.stdlib_module_names:
                continue
            if module == "nexa.composition" or module.startswith("nexa.composition."):
                continue
            if module == "entrypoints" or module.startswith("entrypoints."):
                continue
            unexpected.append(module)
    return unexpected


def _entrypoint_violations(entrypoints: Path) -> dict[Path, list[str]]:
    violations = {}
    for path in sorted(entrypoints.rglob("*.py")):
        relative = path.relative_to(entrypoints)
        package = ".".join(("entrypoints", *relative.parent.parts))
        unexpected = _entrypoint_imports(path, package)
        if unexpected:
            violations[relative] = unexpected
    return violations


def test_entrypoints_only_import_stdlib_or_composition():
    assert _entrypoint_violations(BACKEND / "src" / "entrypoints") == {}


def test_entrypoint_whitelist_checks_subpackages(tmp_path):
    sandbox = _sandbox(tmp_path / "entrypoint_probe")
    _probe(sandbox, "entrypoints/helpers/__init__.py", "from .. import cli\n")
    probe = _probe(sandbox, "entrypoints/helpers/probe.py", "from . import sibling\n")
    _probe(sandbox, "entrypoints/helpers/sibling.py", "")
    entrypoints = sandbox / "src" / "entrypoints"
    assert _entrypoint_violations(entrypoints) == {}

    probe.write_text(
        "from yaml import safe_load\n"
        "from nexa import composition, contracts\n"
        "from ...nexa import composition\n"
    )
    assert _entrypoint_violations(entrypoints) == {
        Path("helpers/probe.py"): [
            "yaml.safe_load",
            "nexa.contracts",
            "<invalid-relative-import>.composition",
        ]
    }


@pytest.mark.parametrize(
    ("import_statement", "allowed"),
    [
        ("import nexa.l4_capabilities.knowledge", True),
        ("from nexa.l4_capabilities import knowledge", True),
        ("from nexa.l4_capabilities.knowledge import index", True),
        ("from nexa.l4_capabilities.knowledge.index import VALUE", True),
        ("import nexa.l4_capabilities", False),
        ("from nexa.l4_capabilities import catalog", False),
        ("import nexa.l4_capabilities.catalog", False),
        ("from nexa.l4_capabilities import tools", False),
        ("import nexa.l4_capabilities.tools", False),
        ("import nexa.l4_capabilities.biz.queries", False),
        ("import nexa.l4_capabilities.biz.commands", False),
        ("from nexa.contracts.ports import connector_write", False),
    ],
)
def test_l2_direct_l4_imports_are_limited_to_knowledge(tmp_path, import_statement, allowed):
    sandbox = _sandbox(tmp_path / "l2_probe")
    _probe(sandbox, "nexa/l4_capabilities/catalog.py", "")
    _probe(sandbox, "nexa/l4_capabilities/knowledge/index.py", "VALUE = True\n")
    _probe(sandbox, "nexa/l2_application/_probe.py", f"{import_statement}\n")
    _assert_import_linter(sandbox, allowed)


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
        (
            "entrypoint_contracts",
            "entrypoints/_probe.py",
            "from nexa.contracts import run\n",
            False,
        ),
        (
            "entrypoint_yaml",
            "entrypoints/_probe.py",
            "import yaml\n",
            True,
        ),
    ]
    for name, relative, source, expected in probes:
        isolated = _sandbox(tmp_path / name)
        _probe(isolated, relative, source)
        _assert_import_linter(isolated, expected)
        if name == "entrypoint_yaml":
            assert _entrypoint_violations(isolated / "src" / "entrypoints") == {
                Path("_probe.py"): ["yaml"]
            }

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
        for driver in ("psycopg", "litellm", "openai", "llama_index", "procrastinate"):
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


@pytest.mark.parametrize(
    ("layer", "forbidden"),
    [
        ("l2_application", ("langgraph", "langchain_core")),
        ("l3_scenarios", ("rag_agent",)),
        ("l4_capabilities", ("rag_agent",)),
        (
            "l3_scenarios/catalog/general_chat",
            ("nexa.contracts.ports.knowledge", "nexa.l4_capabilities.knowledge"),
        ),
    ],
)
def test_scenario_layer_dependency_boundaries(layer, forbidden):
    violations = []
    for path in (BACKEND / "src/nexa" / layer).rglob("*.py"):
        package = ".".join(path.parent.relative_to(BACKEND / "src").parts)
        for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                base = node.module or ""
                if node.level:
                    base = resolve_name("." * node.level + base, package)
                modules = [base, *(f"{base}.{alias.name}" for alias in node.names)]
            else:
                continue
            violations.extend(
                (path, module)
                for module in modules
                if any(module == name or module.startswith(f"{name}.") for name in forbidden)
            )
    assert not violations


def test_l2_has_no_scenario_graph_node_names():
    from nexa.l3_scenarios.catalog.business_ops.scenario import BusinessOpsScenario
    from nexa.l3_scenarios.catalog.knowledge_qa.graphs.adaptive import build_adaptive_graph
    from nexa.l3_scenarios.catalog.knowledge_qa.graphs.agentic import build_agentic_graph
    from nexa.l3_scenarios.catalog.knowledge_qa.graphs.rag_qa import build_rag_graph

    class _Checkpoints:
        def open_session(self, thread_id, checkpoint_id):
            raise AssertionError("architecture gate does not execute the graph")

    names = {"reply"}
    for graph in (build_rag_graph(), build_adaptive_graph(), build_agentic_graph()):
        names.update(set(graph.get_graph().nodes) - {"__start__", "__end__"})
    names.update(BusinessOpsScenario(None, _Checkpoints()).graph_nodes())
    violations = []
    for path in (BACKEND / "src/nexa/l2_application").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(), filename=str(path))):
            if isinstance(node, ast.Constant) and isinstance(node.value, str):
                value = node.value
            elif isinstance(node, ast.Name):
                value = node.id
            elif isinstance(node, ast.Attribute):
                value = node.attr
            else:
                continue
            if value in names:
                violations.append((path, node.lineno, value))
    assert not violations
