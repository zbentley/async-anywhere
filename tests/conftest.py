"""Suite-wide options, the backends async tests run on (see pytest_generate_tests()), and the strict teardown every test
gets: see strict_teardown()."""

from __future__ import annotations

import asyncio
import gc
import logging
import os
import sys
from collections.abc import Callable
from contextlib import suppress
from weakref import WeakSet

import pytest
from _pytest.threadexception import ThreadExceptionMeta, thread_exceptions as thread_exceptions_key

from async_anywhere.executors import EventLoopExecutor

pytest.register_assert_rewrite("tests.test_executors.utils")  # Before test modules import it
from tests.test_executors.utils import LoggerWatcher, tracked  # noqa: E402

if sys.platform == "win32":
    uvloop = None  # No Windows build: see pyproject.toml
else:
    import uvloop


class LogsErrors:
    # Custom loop mixin that has better error capturing to work around https://github.com/agronholm/anyio/issues/1534
    # TODO remove this once that issue is fixed.

    def call_exception_handler(self, context):
        if self.get_exception_handler() is not None:
            self.default_exception_handler(context)
        super().call_exception_handler(context)


class AsyncioLoop(LogsErrors, asyncio.EventLoop):
    # TODO remove after https://github.com/agronholm/anyio/issues/1534 fixed
    pass


if uvloop is not None:

    class UvloopLoop(LogsErrors, uvloop.Loop):
        # TODO remove after https://github.com/agronholm/anyio/issues/1534 fixed
        pass


def pytest_addoption(parser):
    parser.addoption(
        "--torture",
        action="store_true",
        help="Repeat each test 50 times (unless --count is given), scale up tests' inline loops and thread fan-outs (see "
        "the scale fixture), and switch threads as often as the interpreter can",
    )
    parser.addoption(
        "--asyncio-debug-all",
        action="store_true",
        help="Run every event loop, workers' and tests' alike, in asyncio's debug mode",
    )


def pytest_configure(config):
    if config.getoption("torture"):
        if config.option.count == 1:  # pytest-repeat's default
            config.option.count = 50
        sys.setswitchinterval(1e-6)
    if config.getoption("asyncio_debug_all"):
        os.environ["PYTHONASYNCIODEBUG"] = "1"  # Read by each loop as it's made, as asyncio.new_event_loop() makes them


def pytest_xdist_auto_num_workers(config):
    # Run 8 parallel workers by default. Even if we only have one or two cores this will still bring a speedup, since
    # the tests don't do much CPU contention and are primarily occupied with structured waiting/wakeups. If that proves
    # wrong and tests end up overloading CI workers and timing out, this can be lowered.
    return 8


def pytest_collection_finish(session):
    # Freezing what's alive (mostly collection's, and never garbage) so that strict_teardown()'s collections skip it
    gc.collect()
    gc.freeze()


def pytest_generate_tests(metafunc):
    # Async tests (which anyio's plugin runs) run on lots of different backends. Set those backends up correctly.
    if "anyio_backend" in metafunc.fixturenames:
        # TODO simplify after https://github.com/agronholm/anyio/issues/1534 fixed
        backends = {
            "asyncio": ("asyncio", {"loop_factory": AsyncioLoop}),
            # A timeout's signal fails a test that hangs, but anyio's trio runner then waits forever for the run to end
            "trio": pytest.param(("trio", {}), marks=pytest.mark.timeout(method="thread")),
        }
        if uvloop is not None:
            backends["uvloop"] = ("asyncio", {"loop_factory": UvloopLoop})
        marker = metafunc.definition.get_closest_marker("backends")
        names = [
            name
            for name in (marker.args if marker else ("asyncio", "uvloop"))
            if uvloop is not None or name != "uvloop"
        ]
        metafunc.parametrize("anyio_backend", [backends[name] for name in names], ids=names)


@pytest.fixture
def anyio_backend():
    """Overrides anyio's, whose own params would clash with pytest_generate_tests(), which gives this its value."""
    raise AssertionError("anyio_backend is parametrized by pytest_generate_tests()")


@pytest.fixture
def scale(request) -> int:
    """How many times over tests run their inline loops and thread fan-outs: 10 under --torture."""
    return 10 if request.config.getoption("torture") else 1


@pytest.fixture
def thread_exceptions(request) -> Callable[[], list[BaseException | None]]:
    """Drains, when called, the exceptions threads raised in the background, which pytest's threading.excepthook collects, and fails
    the test for, at the end of each phase: unless the test drains them first."""
    queue = request.config.stash[thread_exceptions_key]

    def drain():
        drained = []
        while queue:
            entry = queue.popleft()
            drained.append(entry.exc_value if isinstance(entry, ThreadExceptionMeta) else entry)
        return drained

    return drain


@pytest.fixture(autouse=True)
def strict_teardown(request, caplog):
    """Fails the test if it left a worker running (stopping it, so it can't spill into later tests), or asyncio logged an
    error (unless it's marked logs_asyncio_errors). Collects garbage first, so that finalizers' warnings and asyncio's
    reports of what was never retrieved land on this test. pytest itself fails the test for exceptions threads raised
    that the test didn't drain (see thread_exceptions), and for warnings, which filterwarnings makes errors."""
    before = WeakSet(tracked(EventLoopExecutor))
    yield
    problems = []
    # By membership: iterating a WeakSet races other threads freeing what's in it (before 3.14, whose iteration copies)
    for worker in [worker for worker in tracked(EventLoopExecutor) if worker not in before]:
        if worker.state is not worker.Shutdown:
            problems.append(f"{worker!r} was left running")
            with suppress(BaseException):
                worker.shutdown(wait=False, cancel_futures=True).result(2)
        worker._thread.join(2)
        if worker._thread.is_alive():
            problems.append(f"{worker!r}'s thread never finished")
    gc.collect()  # Else cyclic garbage's reports (never-retrieved tasks, finalizers' warnings) land on a later test
    if not request.node.get_closest_marker("logs_asyncio_errors"):
        problems.extend(
            f"asyncio logged an error in {when}: {record.getMessage()}"
            for when in ("call", "teardown")
            for record in caplog.get_records(when)
            if record.name == "asyncio" and record.levelno >= logging.ERROR
        )
    if problems:
        pytest.fail("\n".join(problems), pytrace=False)


# TODO remove after https://github.com/agronholm/anyio/issues/1534 fixed
@pytest.hookimpl(wrapper=True)
def pytest_runtest_protocol(item, nextitem):
    ran = yield
    with LoggerWatcher(logging.getLogger("asyncio")) as watcher:
        gc.collect()  # Again, as pytest lets go of what it held for the test (its logs, say) after strict_teardown()
    errors = [f"asyncio logged an error late: {r.getMessage()}" for r in watcher.records if r.levelno >= logging.ERROR]
    if len(errors) > 0 and not item.get_closest_marker("logs_asyncio_errors"):
        call = pytest.CallInfo.from_call(lambda: pytest.fail("\n".join(errors), pytrace=False), "teardown")
        item.ihook.pytest_runtest_logreport(report=item.ihook.pytest_runtest_makereport(item=item, call=call))
    return ran
