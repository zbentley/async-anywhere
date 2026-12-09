r"""
Note:
    Users interacting with exception classes defined in this module must follow these rules:

    - Do not subclass or manually construct :py:class:`AsyncAnywhereException` or any subclass thereof from user code.
    - Treat instances of :py:class:`AsyncAnywhereException` as immutable. Changing any fields on them may break
      functionality. Standard automatic mutation via the Python runtime (e.g. call stack stitching) is permitted.

"""

from __future__ import annotations

import asyncio
import concurrent.futures
import copyreg
import os
from abc import ABC
from copy import copy
from enum import Enum
from typing import TYPE_CHECKING, final, Self

if TYPE_CHECKING:
    from async_anywhere.state_tracker import State, StateTracker


__all__ = [
    "AsyncAnywhereException",
    "CleanStop",
    "StateTrackerError",
    "EventLoopExecutorBroken",
    "EventLoopExecutorForked",
    "JobCancelledByExecutorShutdown",
    "EventLoopExecutorStopped",
    "WouldBlock",
]


# ABC in a class's own bases marks one we never instantiate: only a marker, as BaseException.__new__() checks nothing
class AsyncAnywhereException(ABC, Exception):
    r"""
    All custom (non-stdlib) exceptions raised by this library are subclasses of this class.

    All :py:class:`AsyncAnywhereException`\ s can be pickled/unpickled/copied and shared between processes.

    Code in this library that raises exceptions (including stdlib Exceptions and :py:exc:`AsyncAnywhereException`\ s)
    does so in a way that does not artificially prolong object lifetimes (e.g. this library will not raise errors whose
    handling or storage results in an event loop not being garbage collected when it should be). If you find that this
    is not the case in a specific situation, :ref:`file a bug <reporting_issues>`.
    """

    __slots__ = ()

    def __reduce__(self):
        # For copy and pickle: recreate from args (for some, a formatted message) without calling __init__, which may
        # not take them
        return copyreg.__newobj__, (type(self), *self.args), vars(self)

    def copy(self, *causes: BaseException) -> Self:
        """Returns a deep copy of this exception object, optionally with additional ``__causes__`` added to its lineage.

        :meta private:
        """
        return AsyncAnywhereException.copy_exception(self, *causes)

    @final
    @staticmethod
    def copy_exception[E: BaseException](error: E, *causes: BaseException) -> E:
        """A copy of `error` to raise in its place: the interpreter changes an exception's traceback and context as it's
        raised, as add_note() does its notes, so raising one that others may be raising too would mix theirs into it. The
        copy starts from the original's traceback, and is raised from `causes`, each from the next, if any are given, or
        else from what the original was. Only for exceptions that copy.copy() round-trips: builtins and ours, not users'
        in general.

        :meta private:
        """
        new = copy(error).with_traceback(error.__traceback__)
        new.__context__ = error.__context__
        if len(notes := getattr(error, "__notes__", ())) > 0:
            new.__notes__ = list(notes)
        if len(causes) > 0:
            # Copying all but the last, whose cause is kept
            new.__cause__ = AsyncAnywhereException.copy_exception(*causes) if len(causes) > 1 else causes[0]
        else:
            new.__cause__, new.__suppress_context__ = error.__cause__, error.__suppress_context__
        return new


# Futures


class WouldBlock(AsyncAnywhereException, RuntimeError):
    """Raised when synchronously waiting for an action performed by ``async_anywhere`` would block in an environment
    where blocking is not allowed.

    For example, this is raised from :py:meth:`AwaitableFuture.result` when that method needs to synchronously wait for
    a future to complete from a thread or event loop that the user marked as forbidden for blocking waits via the
    ``prevent_blocking_wait_within`` parameter of :py:meth:`AwaitableFuture.__init__`.
    """

    def __init__(self, subject, environment) -> None:
        """:meta private:"""
        # A thread or loop, or else a BlockingSentinel, from _util: named as users find them
        if isinstance(environment, Enum):
            environment = f"- AwaitableFuture.{environment.name}"
        else:
            environment = f"in {environment!r}"
        super().__init__(
            f"Waiting for {subject!r} would deadlock {environment} (configured via prevent_blocking_wait_within)"
        )


# State trackers


class StateTrackerError(AsyncAnywhereException, asyncio.InvalidStateError, concurrent.futures.InvalidStateError):
    r"""Raised when invalid configuration is requested for or invalid actions are performed on a
    :py:class:`StateTracker`."""

    def __init__(
        self,
        source: StateTracker,
        msg: str,
        *states: State,
    ):
        """:meta private:"""
        desc = self._state_names(*states)
        errprefix = f"{source.__class__.__qualname__}[state={source.state.name}]"
        super().__init__(f"{errprefix}: {msg.strip(" :")}: {desc}")

    @staticmethod
    def _state_names(*states: State) -> str:
        assert len(states) > 0
        if len(states) == 1:
            return states[0].name
        return f'one of {", ".join(sorted(s.name for s in states))}'


# Executors


class EventLoopExecutorStopped(AsyncAnywhereException, Exception):
    """
    Indicates that an :py:class:`EventLoopExecutor` has :ref:`stopped <stopping>`, and why.

    Raised (and sometimes returned) from various EventLoopExecutor functions, and may also be raised from :term:`job`
    futures when jobs are aborted due to executor stop."""

    def __init__(self, summary: str, cause: BaseException | None = None):
        """:meta private:"""
        super().__init__(summary)
        self.__cause__ = cause


class CleanStop(EventLoopExecutorStopped):
    r"""Indicates that an :py:class:`EventLoopExecutor` stopped without error: because it expired, because it was shut
    down without :ref:`cancelling <cancellation>` any :term:`job`\ s, or because its :term:`main task` returned.

    In-flight jobs are generally waited on to completion rather than cancelled, though they may still be cancelled (if
    the main task returned, or by a later ``EventLoopExecutor.shutdown(cancel_futures=True)``). The main task, if still
    running, is cancelled regardless. See :ref:`cancellation`.
    """


class EventLoopExecutorBroken(EventLoopExecutorStopped, ABC):
    """Indicates that an :py:class:`EventLoopExecutor` cannot perform the requested action(s) because it was stopped
    due to an internal error or unsupported state."""


class EventLoopExecutorForked(EventLoopExecutorBroken):
    """Indicates that an :py:class:`EventLoopExecutor` cannot perform the requested action(s) because it was created in
    a parent process and cannot be used in a forked child. See
    :ref:`fork_safety` for more information."""

    def __init__(self, summary: str = "", cause: BaseException | None = None):
        """:meta private:"""
        super().__init__(summary or f"forked into process {os.getpid()}", cause)


class JobCancelledByExecutorShutdown(AsyncAnywhereException, concurrent.futures.CancelledError):
    r"""Raised after waiting for an :py:class:`EventLoopExecutor`'s :term:`job` that has been
    :ref:`cancelled <cancellation>` due to an executor stop condition that cancels running work (e.g.
    ``EventLoopExecutor.shutdown(cancel_futures=True)``). Jobs are generally waited on to completion before this error
    is raised. If a job handles the cancellation (e.g. returns a value anyway), waiters get that outcome instead."""

    @classmethod
    def from_cancellation(
        cls,
        cancelled: asyncio.CancelledError | EventLoopExecutorStopped,
        stopped: EventLoopExecutorStopped | None = None,
    ) -> Self:
        """For a job cancelled by a stop: given its asyncio.CancelledError, and why the executor stopped; or, for a job
        never started, why the executor stopped. Always ``raise from`` -ed a copy of the original stop cause.

        :meta private:
        """
        if isinstance(cancelled, EventLoopExecutorStopped):
            interrupted, stopped = cls(), cancelled
        else:
            interrupted = cls(*cancelled.args).with_traceback(
                cancelled.__traceback__
            )  # Ending where the job was cancelled
        interrupted.__cause__ = stopped.copy()
        return interrupted
