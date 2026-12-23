"""Checks that the package and its subpackages can be imported."""

import importlib

import pytest

SUBPACKAGES = ["producers", "streaming", "detection", "reference", "watchlist"]


@pytest.mark.parametrize("name", SUBPACKAGES)
def test_subpackage_imports(name: str) -> None:
    module = importlib.import_module(f"fadewatch.{name}")
    assert module.__name__ == f"fadewatch.{name}"
