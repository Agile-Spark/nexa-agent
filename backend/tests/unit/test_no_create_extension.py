import ast
import re
from pathlib import Path

BACKEND = Path(__file__).resolve().parents[2]
CREATE_EXTENSION = re.compile(r"(?:^|;)\s*CREATE\s+EXTENSION\b", re.IGNORECASE | re.MULTILINE)


def test_runtime_never_creates_extensions() -> None:
    for root in (BACKEND / "src", BACKEND / "migrations"):
        for path in root.rglob("*.py"):
            for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    assert not CREATE_EXTENSION.search(node.value), path
        for path in root.rglob("*.sql"):
            assert not CREATE_EXTENSION.search(path.read_text(encoding="utf-8")), path
