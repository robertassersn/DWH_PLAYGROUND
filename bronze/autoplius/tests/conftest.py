import sys
from pathlib import Path

import pytest

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE.parent))


@pytest.fixture
def load():
    def _load(name):
        return (HERE / "fixtures" / name).read_text(encoding="utf-8")
    return _load
