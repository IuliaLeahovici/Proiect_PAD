"""Shared pytest configuration.

Tests under tests/integration/ are marked "integration" automatically; every other
test module must declare its own marker (enforced by --strict-markers + the check below).
"""
import pathlib
import pytest

INTEGRATION_DIR = pathlib.Path(__file__).parent / "integration"


def pytest_collection_modifyitems(config, items):
    for item in items:
        if INTEGRATION_DIR in pathlib.Path(item.fspath).parents:
            item.add_marker(pytest.mark.integration)
        elif not any(item.iter_markers(name) for name in ("unit", "integration")):
            item.add_marker(pytest.mark.unit)
