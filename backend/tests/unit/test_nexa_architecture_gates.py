from pathlib import Path


def test_ci_workflow_contains_required_commands():
    text = Path(__file__).parents[3].joinpath(".github/workflows/ci.yml").read_text()
    for token in (
        "push:",
        "pull_request:",
        "uv sync",
        "uv run ruff check .",
        "uv run ruff format --check .",
        "uv run lint-imports",
        "uv run pytest",
        "npm ci",
        "npm run lint",
        "npm run typecheck",
        "npm run build",
    ):
        assert token in text
