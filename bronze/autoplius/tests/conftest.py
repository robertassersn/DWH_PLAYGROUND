import sys
from pathlib import Path

import pytest

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parent / "functions"))


@pytest.fixture
def load():
    def _load(name):
        return (HERE / "fixtures" / name).read_text(encoding="utf-8")
    return _load


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    """Tests never reach autoplius.lt: any real HTTP call fails the test."""
    import requests

    def refuse(*args, **kwargs):
        raise AssertionError(f"network call in a test: {args[1:2] or kwargs.get('url')}")
    monkeypatch.setattr(requests.Session, "request", refuse)
