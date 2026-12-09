"""Utilities for EventLoopExecutor's tests: harnesses holding workers as code using them would, which tests synchronise
with through AwaitableFutures (awaitable on the tests' loops, waited on with result() from any thread, and not reset by
a fork), LoggerWatcher to wait for what workers log, settled() to know a worker's loop has run what was queued on it,
running() to stop workers and wait for them, and forked() to run assertions in a forked process."""

from __future__ import annotations

import asyncio
import functools
import logging
import os
import re
import signal
import sys
import tempfile
import time
import traceback
from typing import Generic, TypeVar, Union

import anyio
import pytest

from async_anywhere._util.fork_safety import ForkSafeInstanceTracker
from async_anywhere.executors import EventLoopExecutor
from async_anywhere.futures import AwaitableFuture, UncancellableAwaitableFuture

# For tests whose short timings an overloaded machine can upset: reran on failure, but not after a hang
TIMING_SENSITIVE = pytest.mark.flaky(reruns=2, rerun_except="from pytest-timeout")

# From Python 3.14, asyncio records who awaits what, so current_job() finds jobs from tasks they await: before, from
# their own tasks alone
AWAITED_BY = hasattr(asyncio.Future, "_asyncio_awaited_by")


class LoggerWatcher(logging.Handler):
    """Records what a logger logs, at every level (which it enables), on any thread, for saw() to wait on: for good, or
    until `with LoggerWatcher(logger) as watcher:` leaves its block."""

    def __init__(self, logger: logging.Logger):
        super().__init__()
        self.logger, self.records, self._waiting, self._level = logger, [], [], logger.level
        logger.setLevel(logging.DEBUG)
        logger.addHandler(self)

    def __enter__(self) -> LoggerWatcher:
        return self

    def __exit__(self, *_):
        self.logger.removeHandler(self)
        self.logger.setLevel(self._level)

    def saw(self, match: str | re.Pattern, times=1) -> AwaitableFuture[logging.LogRecord]:
        """Resolved with the `times`th record, since watching began, whose message contains `match` (a str), or in which
        `match` (a Pattern) finds a match: at once, if it was logged already. Records' `created` is time.time()'s."""
        future = AwaitableFuture()
        with self.lock:  # Which handle() holds around emit()
            if not self._found(match, times, future):
                self._waiting.append((match, times, future))
        return future

    def emit(self, record):
        self.records.append(record)
        self._waiting = [waiter for waiter in self._waiting if not self._found(*waiter)]

    def _found(self, match: str | re.Pattern, times: int, future: AwaitableFuture) -> bool:
        messages = [(record, record.getMessage()) for record in self.records]
        if isinstance(match, re.Pattern):
            found = [record for record, message in messages if match.search(message)]
        else:
            found = [record for record, message in messages if match in message]
        if len(found) < times:
            return False
        future.set_result_if_not_done(found[times - 1])  # Unless its waiter gave up on it
        return True


class bridge:
    """Bridges a method of a Harness to its worker, as harness.method(...), marking each call as its job starts."""

    def __init__(self, fn):
        self.fn = fn

    def __get__(self, harness, owner=None):
        if harness is None:
            return self
        method = self.fn.__get__(harness)

        @functools.wraps(method)
        async def marked(*args, **kwargs):
            harness.mark(method.__name__)
            return await method(*args, **kwargs)

        return harness.worker.bridge(marked)


class Harness:
    """A worker, held as code using EventLoopExecutor would hold one, with what tests give it: bridged methods (see
    bridge), _run() as its parent task, idle_timeout, and a logger of its own, which `log` (a LoggerWatcher) watches.
    The worker's attributes are its too. By default, _run() awaits runloop, which the test can resolve to end it, and
    which an interrupt cancels."""

    idle_timeout = float("inf")

    def __init__(self):
        self._marks, self._counts = {}, {}
        self.runloop = AwaitableFuture()
        logger = logging.Logger(type(self).__qualname__)  # Not getLogger()'s, which are kept for ever, and shared
        logger.parent = logging.root  # Propagating, as getLogger()'s do, to pytest's capture
        self.log = LoggerWatcher(logger)
        self.worker = EventLoopExecutor(main=self._parent, idle_timeout=self.idle_timeout, logger=logger)

    def __getattr__(self, name):
        if name == "worker":  # Not yet set
            raise AttributeError(name)
        return getattr(self.worker, name)

    def reached(self, name, times=1) -> UncancellableAwaitableFuture:
        """Resolved, with what mark() was given, once `name` has been marked `times` times: bridged methods are marked
        as their jobs start; _run() as it starts ("_run") and ends ("_run ended"); the worker as it stops and shuts down,
        by done callbacks on wait_for_state()'s futures (never run in forked processes), with what they saw ("stopped" and "shutdown");
        and anything else as harnesses, or tests, mark() it ("release",
        say, for what a harness awaits until the test releases it)."""
        # Uncancellable, as a cancelled task awaiting one would cancel it for every other waiter. setdefault(), as tests'
        # threads call this too.
        return self._marks.setdefault((name, times), UncancellableAwaitableFuture())

    def mark(self, name, value=None):
        times = self._counts[name] = self._counts.get(name, 0) + 1  # Each name only ever on one thread
        self.reached(name, times).set_result(value)

    async def _parent(self, worker):
        self.worker = worker  # Before the constructor returns it, as _run() may want it at once
        # Before anything else on its loop could stop it. Kept, as the worker holds what waits for its states weakly.
        self._stops = worker.wait_for_state(worker.Stopping, worker.Shutdown), worker.wait_for_state(worker.Shutdown)
        self._stops[0].add_done_callback(lambda _: self.mark("stopped", (worker.is_current_executor(), worker.state)))
        self._stops[1].add_done_callback(
            lambda _: self.mark("shutdown", (worker.is_current_executor(), worker.state, worker._loop.is_closed()))
        )
        self.mark("_run")  # Which then runs on to its first await before the worker's loop does anything else
        try:
            await self._run()
        finally:
            self.mark("_run ended")  # In the same step as the parent task's task ends

    async def _run(self):
        await self.runloop


class Works(Harness):
    @bridge
    async def work(self, seconds=0.0, result="done"):
        await asyncio.sleep(seconds)
        return result

    @bridge
    async def waits_for(self, future: AwaitableFuture):
        return await future  # Until the test resolves it

    @bridge
    async def nested(self, seconds):
        await self.work()  # Made on the worker's own thread, so this call's nested one ends long before it does
        await asyncio.sleep(seconds)
        return "outer done"


# tidy(), a call, and tidies(), which any task can await, clean up as they're cancelled: awaiting "release", which a
# second cancellation would cut short, then marking "tidied" with how many times their task was asked to cancel
class Tidy(Works):
    @bridge
    async def tidy(self):
        await self.tidies()

    async def tidies(self):
        self.mark("tidies")
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            await self.reached("release")  # Cleanup that awaits. Cancelling this again would cut it short.
            self.mark("tidied", asyncio.current_task().cancelling())
            raise


class BlocksLoop(Works):
    @bridge
    async def blocks(self, after: AwaitableFuture | None = None):
        if after:
            await after
        self.mark("blocked")
        self.reached("release").result(5)  # Blocking the worker's loop, synchronously, until the test releases it


class SlowStop(Works):
    async def _run(self):
        try:
            await self.runloop
        except asyncio.CancelledError:
            await asyncio.sleep(0.15)
            raise


def reason(worker: EventLoopExecutor | Harness) -> str:
    return worker.wait_for_state(worker.Stopping, worker.Shutdown).result().args[0]


def stop_begun(worker: EventLoopExecutor | Harness, cancel_futures=False) -> UncancellableAwaitableFuture:
    """Shuts the worker down without waiting, returning a future for the stop having begun, rather than shutdown()'s, for
    the worker having finished."""
    worker.shutdown(wait=False, cancel_futures=cancel_futures)
    return worker.wait_for_state(worker.Stopping, worker.Shutdown)


# Resolved once the worker's loop has run every callback queued before this (a stop's, or a caller's cancellation, say),
# then what those queued in turn (the wakeups of tasks they cancelled): proven, as the loop runs callbacks in order
def settled(worker: EventLoopExecutor | Harness) -> AwaitableFuture:
    done = AwaitableFuture()
    worker._loop.call_soon_threadsafe(worker._loop.call_soon, done.set_result, None)
    return done


W = TypeVar("W", bound=Union[EventLoopExecutor, Harness])


class running(Generic[W]):
    """`with running(cls, *args, **kwargs) as worker:` (or `async with`) constructs a worker (or harness), and on leaving
    stops it, interrupting, and waits for it to finish, its thread included."""

    def __init__(self, cls: type[W] = EventLoopExecutor, /, *args, **kwargs):
        self.worker = cls(*args, **kwargs)

    def __enter__(self) -> W:
        return self.worker

    def __exit__(self, *_):
        self.worker.shutdown(wait=False, cancel_futures=True).result(5)
        self.worker._thread.join(5)
        assert not self.worker._thread.is_alive()

    async def __aenter__(self) -> W:
        return self.worker

    async def __aexit__(self, *_):
        with anyio.fail_after(5):  # So it works on any of anyio's backends
            await self.worker.shutdown(wait=False, cancel_futures=True)
        await anyio.to_thread.run_sync(self.worker._thread.join, 5)
        assert not self.worker._thread.is_alive()


def tracked[T](kind: type[T]) -> set[T]:
    """The instances of kind that async_anywhere._util.fork_safety tracks."""
    return {
        instance
        for tracker in ForkSafeInstanceTracker.instances
        # Copied under its lock: on free-threaded builds, iterating a set subclass (as list() does) races other threads
        for registration in set.copy(tracker)
        if isinstance(instance := registration(), kind)
    }


class forked:
    """`with forked() as f:` forks, returning on both sides of the fork, and `if f.child:` runs assertions in the child.

    The child's stdout and stderr (fds 1 and 2, and sys.stdout and sys.stderr) go to a temporary file, as does the
    traceback of whatever leaves the block, and it always exits as it leaves the block, with os._exit(0): pytest's
    machinery mustn't carry on in it. The parent, as it leaves the block, waits for the child (killing it if it hasn't
    exited after `timeout` seconds), and fails the test if it wrote anything, or didn't exit cleanly. With wait=False,
    the parent waits only once it calls check(): a parent forking on a worker's thread shouldn't block its loop, so it
    can return `f` for the test to check(), or check() in a thread."""

    def __init__(self, timeout: float = 10, wait: bool = True):
        self.timeout, self.wait = timeout, wait

    def __enter__(self):
        self._file = tempfile.TemporaryFile(buffering=0)  # Unlike a pipe, never full
        self.pid = os.fork()
        self.child = self.pid == 0
        if self.child:
            os.dup2(self._file.fileno(), 1)
            os.dup2(self._file.fileno(), 2)
            sys.stdout = sys.stderr = open(2, "w", buffering=1, errors="backslashreplace", closefd=False)
        return self

    def __exit__(self, kind, error, tb):
        if not self.child:
            if self.wait:
                self.check()
            return
        try:
            if error is not None:
                sys.stderr.write("".join(traceback.format_exception(error)))
            sys.stderr.flush()
        finally:
            os._exit(0)

    def check(self):
        """Waits for the child, and fails the test if it wrote anything, or didn't exit cleanly: see forked."""
        deadline, hung = time.monotonic() + self.timeout, False
        while not (waited := os.waitpid(self.pid, os.WNOHANG))[0]:
            if hung := time.monotonic() > deadline:
                os.kill(self.pid, signal.SIGKILL)
                waited = os.waitpid(self.pid, 0)
                break
            time.sleep(0.01)
        self._file.seek(0)
        output = self._file.read().decode(errors="replace")
        self._file.close()
        if hung:
            pytest.fail(f"child {self.pid} hung, so was killed after {self.timeout}s, having written:\n{output}")
        if output:
            pytest.fail(f"in child {self.pid}:\n{output}", pytrace=False)
        assert os.waitstatus_to_exitcode(waited[1]) == 0
