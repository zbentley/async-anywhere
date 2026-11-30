"""Every EventLoopExecutor test runs with workers on asyncio's own loop, and on uvloop's: see executor_loop()."""

from __future__ import annotations

import pytest

from async_anywhere.executors import EventLoopExecutor
from tests.conftest import UVLOOP

if UVLOOP:
    import uvloop


@pytest.fixture(
    autouse=True, params=["asyncio", "uvloop"] if UVLOOP else ["asyncio"], ids=lambda name: f"executor-{name}"
)
def executor_loop(request, monkeypatch):
    """The loop workers run on, unless a test gives them a loop_factory: asyncio's own, or uvloop's."""
    if request.param == "uvloop":
        # The default attrs bakes into EventLoopExecutor's __init__(), so every worker gets it, however it's constructed
        monkeypatch.setitem(EventLoopExecutor.__init__.__kwdefaults__, "loop_factory", uvloop.new_event_loop)
    return request.param
