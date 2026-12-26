"""What every test starts with."""

from __future__ import annotations

import sys

import pytest


@pytest.fixture(autouse=True)
def _own_helper() -> None:
    """Forget the ``helper`` that the step file of an earlier test has imported.

    Many tests write their own ``helper.py``, and Python would give them the one of that test. This
    does not use monkeypatch, which would then undo its changes after all other fixtures have ended.
    """
    sys.modules.pop("helper", None)
