import ast
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TREES = ("fadewatch", "tests")
# Called by a framework with arguments it chooses.
FRAMEWORK_DECORATORS = (
    "field_validator",
    "model_validator",
    "pytest.fixture",
    "pytest.mark",
)


def python_files() -> list[Path]:
    return sorted(path for tree in TREES for path in (ROOT / tree).rglob("*.py"))


def framework_called(
    *, node: ast.FunctionDef | ast.AsyncFunctionDef, path: Path
) -> bool:
    decorators = [ast.unparse(d) for d in node.decorator_list]
    if any(d.startswith(FRAMEWORK_DECORATORS) for d in decorators):
        return True
    # Python calls the other dunder methods (__exit__, __repr__, ...).
    if node.name.startswith("__") and node.name != "__init__":
        return True
    in_tests = path.relative_to(ROOT).parts[0] == "tests"
    return in_tests and node.name.startswith(("test_", "pytest_"))


def positional_parameters(*, node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    """Parameters a caller may pass by position, other than self and cls.
    Positional-only ones (before a /) are a deliberate choice and not listed."""
    names = [a.arg for a in node.args.args]
    if names and names[0] in ("self", "cls"):
        names = names[1:]
    return names


@pytest.mark.parametrize("path", python_files(), ids=lambda p: str(p.relative_to(ROOT)))
def test_parameters_are_keyword_only(path: Path) -> None:
    """Every function takes its arguments by keyword, so a call names each value
    it passes, and mypy rejects one that does not."""
    tree = ast.parse(path.read_text())
    offenders = [
        f"line {node.lineno}: {node.name}({', '.join(names)})"
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
        and not framework_called(node=node, path=path)
        and (names := positional_parameters(node=node))
    ]

    assert offenders == [], "add a * before these parameters: " + "; ".join(offenders)
