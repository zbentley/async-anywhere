from __future__ import annotations

import asyncio
import logging
import threading
from collections import deque
from collections.abc import Callable, Collection
from datetime import timedelta
from enum import Enum, auto
from functools import cache
from math import inf
from threading import RLock, Thread, current_thread
from typing import final
from weakref import ReferenceType

from async_anywhere._util import fork_safety
from async_anywhere._util.trio import TrioRuntime
from async_anywhere.exceptions import WouldBlock


def to_seconds(value: float | timedelta, name: str, *, require_positive: bool = False) -> float | None:
    """Converts a duration to seconds, with positive infinity as None. Callers guard None on hot paths."""
    if isinstance(value, timedelta):
        value = value.total_seconds()
    elif not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a number of seconds or a timedelta, not {value!r}")
    if require_positive and not value > 0:  # NaN too
        raise ValueError(f"{name} must be positive, not {value!r}")
    return None if value == inf else value


class BlockingSentinel(Enum):
    """Sentinels for the ``prevent_blocking_wait_within`` parameter of :py:meth:`AwaitableFuture.__init__`, which users
    find as AwaitableFuture.AnyEventLoop and AwaitableFuture.BlockingNotAllowed."""

    # So Sphinx shows Literal[BlockingSentinel.AnyEventLoop] as AwaitableFuture.AnyEventLoop, linked to its docs
    __module__, __qualname__ = "async_anywhere.futures", "AwaitableFuture"

    AnyEventLoop = auto()  # Raises WouldBlock instead of blocking if any event loop or trio task is running
    BlockingNotAllowed = auto()  # Raises WouldBlock instead of blocking in all cases


type BlockingEnvironments = Collection[asyncio.AbstractEventLoop | Thread | BlockingSentinel]


@cache
def futures_logger() -> logging.Logger:
    """
    What :py:class:`AwaitableFuture` logs to when un-observed errors or warnings occur (e.g. an :py:exc:`Exception`
    is raised by a callback added via ``add_done_callback``--but not a :py:exc:`BaseException`, those are raised
    and abort callback handling!).

    It's a child of the logger used internally by :py:class:`concurrent.futures.Future` for the same purpose, and is
    constructed and cached lazily. Laziness and child-ness allow user environments which customize the logging behavior
    of :py:class:`concurrent.futures.Future` to affect this logger as well.
    """
    import concurrent.futures._base

    # TODO guard against the symbol moving?
    return concurrent.futures._base.LOGGER.getChild("async_anywhere")


class Toggleable:
    # TODO perf of having a __bool__ *property*?
    __slots__ = ("_value",)

    def __init__(self):
        self._value = False

    def set(self):
        self._value = True

    def __bool__(self):
        return self._value


@final
class ConditionProtected[T](threading.Condition):
    """
    :meta private:

    A threading.Condition with some added behavior, used by internals of this module and *not* for public use.

    Behavior:
        - Faster construction (skips threading.Condition ctor and runs its own).
        - Faster to use as a context manager.
        - Context manager API is slightly more interrupt-safe than Python's, but still not perfect (see __enter__).
        - Fork-safe (lazily, by detecting and resetting itself on-demand after fork, unlike other code in this
          module which tends to be eagerly fork-safe).
        - Wraps a value and produces it via acquire and context manager entry.

    NB: Some hot paths don't use the context manager API because the interpreter machinery of cmgrs creates some
    performance overhead. Using raw acquire/release is signal-safe (as much as it can be) automatically, where using
    the context manager API requires some extra wrangling.
    """

    # __exit__ is a slot, not a method: with-statements look it up on the class, whose slot descriptor gives them this
    # instance's lock's own (C) __exit__, so leaving a with-block runs no Python frame. release is that one too: the
    # same C function as the lock's release(), so letting go after acquire_value() runs none either
    __slots__ = ("_value", "__exit__", "release", "_forks")
    __exit__: Callable[..., None]
    release: Callable[..., None]
    _forks: int  # fork_safety.forks as it was made, or last reset: see _reset_after_fork()

    def __init__(self, value: T):
        # threading.Condition.__init__()'s fields, set without calling it, or its checks of what an RLock has: this is
        # made with each StateTracker. An RLock, not a Lock, which neither __enter__() nor _at_fork_reinit() can handle.
        # Of the lock's methods, copied are just those each completed future uses, and _acquire_restore(): a Python
        # forwarder's entry runs a check, where a KeyboardInterrupt would leave wait() without the lock back. The rest are
        # forwarded below, saving each construction their bound methods.
        self._lock = lock = RLock()
        self._is_owned = lock._is_owned
        self._acquire_restore = lock._acquire_restore

        self.__exit__ = self.release = lock.__exit__  # Bound once, for both
        self._waiters = deque()
        self._value = value
        self._forks = fork_safety.forks

    def __enter__(self) -> T:
        """
        Acquires the lock and returns the value, making sure the lock is released if anything goes wrong during
        acquisition.

        All RLocks and things based on them are, in CPython, interrupt (as in KeyboardInterrupt/signals) unsafe: they
        can, if interrupted while being acquired, be left held. This sucks a lot with regards to context managers,
        because __enter__ can raise before the manager is entered (meaning that __exit__ isn't run) but after the
        manager was mutated (lock was acquired), leaving things in a super deadlock-prone state.

        This problem can't be solved; interrupt-unsafety is a feature of basically all Python code that doesn't manage
        signal delivery directly: https://docs.python.org/3/library/signal.html#note-on-signal-handlers-and-exceptions

        Several things make this worse nowadays for this library's code:
        - Python 3.14 made the window during which context-manager-entry corruption can occur with a stdlib lock wider;
          https://github.com/python/cpython/issues/74174.
        - Lots of code in this library is coordinated with locks and designed to be used from synchronous main-thread
          Python, where signals get delivered by default.
        - We heavily use RLocks and Python context manager wrappers around locks, widening the window further.
        - EventLoopExecutor futures being waited on in the main thread are an area where CTRL+C is likely to hit a lot.
          If it hits during a lock acquire, the executor can get stuck inside its worker thread trying to interact with
          the job. Then, anyone using the executor itself as a contextmanager will hit a deadlock-wait with executor
          shutdown on exit, requiring CTRL+C spamming to shut the process down.

        This method slightly mitigates those risk factors. NOTE, again, that there are plenty of places in this library
        where CTRL+C will cause a hang. This method's "release on BaseException during context manager entry" just
        shaves off a few digits from the probability of it happening in one common case. This library provides no general
        facilities for interrupt-safe Python code. If you want that, run your whole program inside an event loop, move
        signal-sensitive code onto a thread, or use Trio.
        """
        if self._forks != fork_safety.forks:
            self._reset_after_fork()
        try:
            self._lock.acquire()
        except BaseException:
            try:
                # The lock's own (C) release(), not this class's: entering a Python one runs a check before letting go
                self._lock.release()  # Taken, unless acquire() was interrupted waiting: an RLock this thread holds never waits
            except RuntimeError:  # Not taken
                pass
            raise
        return self._value

    # For hot paths, which skip with-statements: `value = c.acquire_value()`, then `try:`, with `c.release()` in its
    # finally. Outside the try: once it returns, the lock is held, and no signal handler runs before the try begins
    acquire_value = __enter__

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        # A method, not the lock's own, as stdlib code calls it: concurrent.futures.wait() and as_completed()
        if self._forks != fork_safety.forks:
            self._reset_after_fork()
        return self._lock.acquire(blocking, timeout)

    def wait(self, timeout: float | None = None) -> bool:
        # Checked before its waiter is added, as acquiring is: else the forking thread, holding it across the fork, would
        # add its waiter to the copy of a list of others', which the next thread to take it would clear, waiter and all
        if self._forks != fork_safety.forks:
            self._reset_after_fork()
        return super().wait(timeout)

    def locked(self) -> bool:
        return self._lock.locked()

    def _release_save(self):  # threading.Condition's own is for a plain Lock, which has no recursion level to save
        return self._lock._release_save()

    def replace_value(self, value: T) -> T:
        """Replaces the value. Not thread-safe unless called while the lock is held."""
        self._value = value
        return value

    def _reset_after_fork(self):
        # Fix lock state after a fork, in the child process. Behavior differs according to what thread is interacting
        # with the lock: the one that forked or another one created later.
        resetting = fork_safety.resetting
        try:
            resetting.acquire()
            if self._forks != fork_safety.forks:
                # Any synchronous/blocking waiters are necessarily on other threads: they were waiting, which means they
                # couldn't've called fork (unless you're forking in a signal handler during a resumable blocking wait,
                # in which case god help you but please stay far away from me), which means their threads no longer
                # exist in the child.
                self._waiters.clear()

                # Nasty bullshit: RLocks know their owner, but only surface it in repr. We need to know the owner, so we can
                # distinguish between "a forked child process that held a lock at the moment of fork" and "a new thread started
                # in a forked child process that wants to use a fork-tainted lock". _is_owned() lies after fork because glibc
                # can report nonexistent thread IDs after a fork.
                # Kept only if held by the thread that forked every process since it was made, or last reset: any other
                # holder vanished at some fork, and a thread here given its ident (as glibc reuses theirs) isn't it
                forkers = fork_safety.forked_by[self._forks :]
                if any(ident != forkers[-1] for ident in forkers) or f" owner={forkers[-1]} " not in repr(self._lock):
                    self._lock._at_fork_reinit()
                self._forks = fork_safety.forks
        finally:
            try:
                resetting.release()
            except RuntimeError:
                pass


@final
class Unlocked:
    """
    The lock of every thread-unsafe StateTracker, as ConditionProtected is of the rest, and what
    ForkSafeInstanceTracker.register_fork_safety() returns with no fork to handle: holding nothing, so one serves all.
    Its methods are builtins, which, unlike functions, don't bind as methods: calling them runs no Python frame.
    """

    __slots__ = ()

    acquire_value = release = __enter__ = bool  # Takes no arguments, returning False
    __exit__ = "".format  # Takes with-statements' arguments, returning "": falsy, so exceptions propagate
    __callback__ = bool  # So that unregistering it, as r.__callback__(r), does nothing: see fork_safety


UNLOCKED = Unlocked()


@final
class BlockingChecker:
    """Where blocking waits for a future would deadlock, so are refused: on given threads, in given event loops (both held
    weakly), in any running event loop or trio task (AnyEventLoop), or anywhere (BlockingNotAllowed)."""

    __slots__ = ("_environments",)

    def __init__(self, environments: BlockingEnvironments = ()):
        # TODO check for perf improvements to be had by combining init and weakened and re-calling init elsewhere?
        self._environments = BlockingChecker._weakened(environments)

    @staticmethod
    def _weakened(environments: Collection) -> tuple:
        # Threads and loops as weak references, so that futures never keep them alive: AnyEventLoop and
        # BlockingNotAllowed as they are
        weakened = []
        for environment in environments:
            if isinstance(environment, (asyncio.AbstractEventLoop, Thread)):
                weakened.append(ReferenceType(environment))
            elif isinstance(environment, BlockingSentinel):
                weakened.append(environment)
            else:
                raise TypeError(
                    f"Blocking waits can be refused in event loops, on threads, or by AnyEventLoop or BlockingNotAllowed, not {environment!r}"
                )
        return tuple(weakened)

    def copy(self, *, add: BlockingEnvironments = ()) -> BlockingChecker:
        """A new checker, refusing what this one does now, and `environments` too."""
        new = BlockingChecker.__new__(BlockingChecker)
        new._environments = self._environments + BlockingChecker._weakened(add)
        return new

    def add(self, environment: asyncio.AbstractEventLoop | Thread | BlockingSentinel):
        # Dropping what's gone, as a SingletonEventLoopExecutor's checker gets a thread for every executor it makes
        kept = [env for env in self._environments if not isinstance(env, ReferenceType) or env() is not None]
        self._environments = (*kept, *BlockingChecker._weakened((environment,)))

    def check(self, subject):
        thread, loop, culprit = current_thread(), asyncio._get_running_loop(), None
        try:
            for environment in self._environments:
                if isinstance(environment, ReferenceType):  # A thread or loop, or None once it's gone
                    if (culprit := environment()) is thread or (loop is not None and culprit is loop):
                        raise WouldBlock(subject, culprit)
                elif environment is BlockingSentinel.BlockingNotAllowed or loop is not None or TrioRuntime.in_task():
                    raise WouldBlock(subject, environment)  # BlockingNotAllowed, or AnyEventLoop in a loop or trio task
        finally:
            del subject, thread, loop, culprit  # Else what this raises would keep them alive, through its traceback
