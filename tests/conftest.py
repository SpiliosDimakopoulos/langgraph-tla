"""Every test runs on the pinned langgraph: line references and patches are for it."""
import importlib.metadata

import pytest

PINNED = "1.3.5"


@pytest.fixture(autouse=True)
def pinned_langgraph():
    assert importlib.metadata.version("langgraph") == PINNED
