"""What every test starts with."""

from __future__ import annotations

import sys

import pytest


@pytest.fixture(autouse=True)
def _own_helper(monkeypatch: pytest.MonkeyPatch) -> None:
    """Forget the ``helper`` that the step file of an earlier test has imported.

    Many tests write their own ``helper.py``, and Python would give them the one of that test.
    """
    monkeypatch.delitem(sys.modules, "helper", raising=False)
