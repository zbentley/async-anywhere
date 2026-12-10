from __future__ import annotations

import asyncio
import concurrent.futures
from concurrent.futures._base import CANCELLED_AND_NOTIFIED, FINISHED, PENDING, RUNNING
from datetime import timedelta
from functools import partial
from threading import Thread
from time import monotonic
from typing import Any, Awaitable, Callable, Self, Collection, Iterable, Final, Literal

from async_anywhere._util import BlockingChecker, BlockingSentinel, futures_logger, to_seconds
from async_anywhere._util.fork_safety import ForkSafeInstanceTracker
from async_anywhere._util.trio import TrioRuntime
from async_anywhere.futures._asyncio import AsyncioAwaitableFuture
from async_anywhere.futures._trio import TrioAwaitableFuture
from async_anywhere.state_tracker import State, StateTracker

# Aliased, as every future registers and unregisters: saving each a lookup through the class
_register_fork_safety = ForkSafeInstanceTracker.register_fork_safety


class _DoneCallbackToken:
    __slots__ = ()


class _ForkAllowedDoneCallbackToken(_DoneCallbackToken):
    __slots__ = ()


# completed_future()'s futures completed with None, one per class
_COMPLETED_WITH_NONE: dict[type, AwaitableFuture] = {}


class AwaitableFuture[T](concurrent.futures.Future[T], StateTracker, Awaitable[T]):
    r"""A future that can be waited on by synchronous *or* asynchronous code; acts like a hybrid of
    :py:obj:`concurrent.futures.Future` and :py:obj:`asyncio.Future`.

    Provides the following behaviors:

    - Calling ``await AwaitableFuture(...)`` can be done from any thread, async event loop context, or :doc:`Trio <trio:index>` task.
    - Synchronous waits with an optional timeout can be performed via :py:meth:`result` or
      :py:meth:`exception`.
    - Any number of event loops, async tasks, or threads can wait on an ``AwaitableFuture`` simultaneously.
    - Users can specify threads or event loops upon which blocking waits are not allowed. This turns a common cause
      of deadlocks (erroneously synchronously waiting for an incomplete future on the loop which was intended to
      complete it) into an error. See the ``prevent_blocking_wait_within`` constructor parameter for more information.
    - Unified and configurable cancellation behavior across asynchronous and synchronous waiters. This
      improves on the underspecified and inconsistent semantics regarding cancellation of
      linked :py:obj:`concurrent.futures.Future`\ s and :py:obj:`asyncio.Future`\ s.
    - Significantly improved performance and reduced locking compared to :py:obj:`concurrent.futures.Future`.
    - Fork-safety: documented and configurable semantics regarding the behavior of incomplete ``AwaitableFuture``
      objects in the presence of :py:func:`os.fork`; see :ref:`future_fork_safety`.
    - :term:`Completing` an ``AwaitableFuture`` on a running event loop's thread also completes any
      :py:obj:`asyncio.Future`-like objects that are linked to it at once, rather than in a later loop tick (which is
      what :py:func:`asyncio.wrap_future` does).
    - Several other convenience methods to save code for common future-related tasks (including lock-free accessors and
      mutators, improved tools for observing future state, and more).

    See :ref:`future_compatibility` for how the standard library's future handling treats ``AwaitableFuture``\ s.

    Example:
        >>> fut = AwaitableFuture(
        ...     # Don't allow accidental calls to .result() within a given event loop
        ...     # or thread, to prevent deadlocks.
        ...     prevent_blocking_wait_within=[asyncio.get_event_loop()],
        ... )
        >>> #
        >>> fut.add_done_callback(
        ...     lambda f: print(f"Future {f} is done!"),
        ...     run_in_forked_child=True, # Optionally allow callbacks in subprocesses
        ... )
        >>> async def foo():
        ...     print(await fut)
        ...
        >>> # Wait from one event loop:
        >>> Thread(target=asyncio.run, args=(foo(),)).start()
        >>> # ... two event loops:
        >>> Thread(target=asyncio.run, args=(foo(),)).start()
        >>> # Set the result from anywhere:
        >>> Thread(target=fut.set_result, args=("All done!",)).start()
        >>> # Wait from event loops without a wrapper (Python 3.14+):
        >>> asyncio.run(fut)
        >>> # ... or synchronously:
        >>> print(fut.result(timeout=1))

    """

    # Running is as an executor's job is once started, which can't be cancelled. Once done, it never transitions again.
    # So once a lock-free read of _last_transition finds it done, rereading it for that state's data can't tear
    _Pending: Final[State] = State(initial=True)
    _Running: Final[State] = State(sources=_Pending)
    _Cancelled: Final[State] = State(
        sources=(_Pending, _Running)
    )  # From Running only in a forked process: see _after_fork_in_child()
    _Succeeded: Final[State] = State(sources=(_Pending, _Running))  # Its transition's data is the result
    _Failed: Final[State] = State(sources=(_Pending, _Running))  # Its transition's data is the exception

    # For prevent_blocking_wait_within: WouldBlock from blocking waits in any running loop or trio task, or anywhere
    AnyEventLoop: Final = BlockingSentinel.AnyEventLoop
    BlockingNotAllowed: Final = BlockingSentinel.BlockingNotAllowed

    __slots__ = (
        "_blocking_checker",  # Makes waits that would deadlock raise WouldBlock (see BlockingChecker), or None
        "_cancel_pending_in_forked_child",
        "_transform_result",
        "_completed_at",
        "_exception_tb",  # See set_exception()
        "_done_callbacks",
        "_waiters",
        "_fork_registration",  # A weak reference to it, tracked by fork_safety until it has finished
    )

    def __init__(
        self,
        *,
        prevent_blocking_wait_within: (
            Collection[
                asyncio.AbstractEventLoop
                | Thread
                | Literal[BlockingSentinel.AnyEventLoop, BlockingSentinel.BlockingNotAllowed]
            ]
            | None
        ) = None,
        cancel_pending_in_forked_child: bool = False,
        transform_result: Callable[[Any], T] | None = None,
        done_callbacks: Iterable[Callable[[Self], Any]] | None = None,
    ):
        r"""
        Cancelling ``await``\ s on this class or on :py:obj:`asyncio.Future`-like objects produced by it
        *immediately* cancels the underlying :py:obj:`concurrent.futures.Future` (if cancellation is allowed; see
        :py:class:`UncancellableAwaitableFuture`), rather than postponing cancellation until a later event loop
        iteration as the stdlib does.

        Args:
            prevent_blocking_wait_within: a Collection of :py:obj:`asyncio.AbstractEventLoop`\ s,
                :py:obj:`threading.Thread`\ s, or the sentinels :py:attr:`AnyEventLoop` and
                :py:attr:`BlockingNotAllowed`; or None. When a collection is passed, this future refuses to be blocked
                on from callers in it: when :py:meth:`result` is called from one of those loops or threads and this
                future is incomplete, an error will be raised instead of allowing ``.result()`` to synchronously block.

                This is provided purely for convenience, since "accidental blocking waits in an event loop" is a very
                easy defect to accidentally introduce.

                Only weak references to supplied event loops and threads are tracked internally.

                If None or an empty collection is passed, no blocking-allowed checks are performed.
            done_callbacks: Any done callbacks to attach to this future at construction time (which can be done much
                faster than with :py:meth:`add_done_callback`). Callbacks will be added with equivalent behavior to
                calling ``add_done_callback(cb)`` with default keyword argument values.
            cancel_pending_in_forked_child: if True, this future will automatically be cancelled in any child
                process created by :py:func:`os.fork` if it is not yet :term:`completed`. If False, this future can
                still be safely waited on after a fork, in the child process (though it may never complete, depending on
                what you are using it for). See :ref:`future_fork_safety`.
            transform_result: a callable which will be called with the arguments of :py:meth:`set_result`, whenever
                ``set_result`` is called. The value returned from that call will be stored as the future's result.

                Warning:
                    ``transform_result`` may be called:

                    - From any thread, process, or event loop.
                    - Any number of times for the same result value.
                    - Even if a result cannot be successfully set (e.g. if the future is already completed).

                    If ``transform_result`` raises an error,  :py:meth:`set_result` will fail and
                    :py:meth:`set_exception` will be called with the error instead.

                    Because of this, code in ``transform_result`` must never block, should perform as few OS
                    interactions as possible, should avoid raising exceptions, and should ideally be as close to a pure
                    (and pure Python) constant-time function as possible.

        """
        # NB: we're deliberately not calling concurrent.future.Future's super().__init__. We replace basically all of
        # that class's internals, and subclass it only to satisfy isinstance() checks performed by stdlib. This class's
        # observable behavior contract (which, per the stdlib's documented warning, is NOT limited to public methods)
        # must remain a superset of concurrent.future.Future's contract.
        StateTracker.__init__(self)
        # Not making a BlockingChecker for None (most futures) saves its call: these are made on hot paths
        # Or a checker made already, passed in, as an executor's are
        if prevent_blocking_wait_within is None or isinstance(prevent_blocking_wait_within, BlockingChecker):
            self._blocking_checker = prevent_blocking_wait_within
        elif len(prevent_blocking_wait_within) == 0:
            self._blocking_checker = None
        else:
            self._blocking_checker = BlockingChecker(prevent_blocking_wait_within)
        self._cancel_pending_in_forked_child = cancel_pending_in_forked_child
        self._transform_result = transform_result
        self._exception_tb = None
        self._completed_at: float | None = None
        # None for most futures: skipping the comprehension saves ~20 ns on hot paths
        self._done_callbacks: dict[_DoneCallbackToken, Callable[[Self], Any]] = (
            {} if done_callbacks is None else {_DoneCallbackToken(): fn for fn in done_callbacks}
        )

        # Mutated only by code in concurrent.futures.wait() and .as_completed(). Contains opaque objects installed and
        # removed by those methods.
        self._waiters = []
        self._fork_registration = _register_fork_safety(self)  # Until it has finished

    @classmethod
    def completed_future(cls, val: T | None = None) -> AwaitableFuture[T]:
        """Returns a completed ``AwaitableFuture`` or a subclass thereof that is :term:`completed`.

        Note:
            Returned futures may not be unique. Their :py:attr:`completed_at` is not meaningful, and will have an
            undefined positive value.

        Args:
            val: The result to complete the returned future with. Defaults to None.
        """
        if val is None and (cached := _COMPLETED_WITH_NONE.get(cls)) is not None:
            return cached
        future = cls()
        future.set_result(val)
        if val is None:  # setdefault(), so threads racing to make the first one all get the one stored
            future = _COMPLETED_WITH_NONE.setdefault(cls, future)
        return future

    def __repr__(self):
        # Unlike concurrent.futures.Future, we don't need to take the lock for repr, since reading the field is atomic.
        # Our repr is similar to, but not the same as, concurrent.futures.Future's repr.
        _, state, data = self.last_transition
        outcome = "" if data is None else f"[{type(data).__name__}]"
        return f"<{type(self).__qualname__} at {id(self):#x} {state.name[1:]}{outcome}>"  # Without its private prefix

    def _after_state_change(self, old_state: State, new_state: State, data: Any):
        """
        :meta private:
        """
        # Under _condition, so concurrent.futures.wait() and as_completed(), which add their waiters under it, miss nothing
        if new_state is self._Running:
            return
        self._completed_at = monotonic()
        for waiter in self._waiters:
            if new_state is self._Succeeded:
                waiter.add_result(self)
            elif new_state is self._Failed:
                waiter.add_exception(self)
            else:
                waiter.add_cancelled(self)
        self._condition.notify_all()

    @property
    def completed_at(self) -> float | None:
        """Returns the timestamp at which this future was completed, or None if it has not yet completed.

        The timestamp returned is a monotonic floating point value that does not necessarily correspond to the system
        time; see :py:func:`time.monotonic` for details.

        Note:
            This function does *not* return the timestamp according to the event loop (if any) that was running when
            a future was completed. However, many/most implementations of :py:meth:`AbstractEventLoop.time <asyncio.loop.time>` return
            values from the same monotonic clock used by this class, so the two values are often safe to compare.
        """
        # Optimistically avoid the lock, since it only gets set once.
        if (completed_at := self._completed_at) is not None:
            return completed_at
        with self._condition:  # Set just after it finishes, under this: so it's set for anyone who has seen it done
            return self._completed_at

    def as_async_future(
        self, loop: asyncio.AbstractEventLoop | None = None, *, require_event_loop: bool = True
    ) -> asyncio.Future[T] | Awaitable[T]:
        r"""
        Returns an :py:obj:`asyncio.Future` or :doc:`Trio <trio:index>` awaitable linked to the invocant such that it
        can be waited on for the invocant's result, or cancelled such that both it and the invocant are cancelled.

        For advanced use-cases only; most code can just ``await AwaitableFuture(...)`` and get the same behavior.

        Use this method if your code needs to handle native asyncio futures, or objects for which
        :py:func:`asyncio.isfuture` is true. While ``AwaitableFuture`` is, as the name suggests, *awaitable*, it is not
        recognized by ``asyncio`` as an async *Future*, just an awaitable. This method may be useful in cases like:

        - You want to pass an ``AwaitableFuture`` to stdlib methods that themselves automatically wrap things that are
          not ``asyncio.Future``\ s in ``asyncio.Future``\ s, but don't want wrapping to reoccur each time you pass
          this class into those functions (for example, you might want to rely on the identity of objects returned by
          functions like :py:func:`asyncio.wait`).
        - You want to pre-construct an ``asyncio.Future`` attached to a different event loop elsewhere in your program
          (that may or may not be running).
        - You want to maximize performance of ``await``\ ing on completed ``AwaitableFuture``\ s on a specific event
          loop (this method is slightly faster than regular ``await AwaitableFuture(..)``, but not much).

        Args:
            loop: The event loop to which the returned :py:obj:`asyncio.Future` should be bound, or None. If None,
                either Trio will be used (if it is running) or the current asyncio event loop will be used.
            require_event_loop: If ``loop`` is None and Trio is not active, the event loop used for the returned
                ``asyncio.Future`` must be running; if ``loop`` is supplied, it must not be closed. Otherwise an error
                will be raised by this method. Just for convenience/runtime bug-checking, since it's easy in async
                Python to attach futures to the wrong event loop or closed event loops.

        Raises:
            :py:obj:`RuntimeError`: if ``require_event_loop=True`` and either ``loop`` is closed, or ``loop`` is None
                and no event loop is running (and Trio is not active).

        Returns:
            :**Outside of Trio**:

            If ``loop`` is a non-Trio event loop or a non-Trio event loop is running, returns an
            :py:obj:`asyncio.Future` (*or subclass thereof*) that is linked to the outcome of the invocant
            ``AwaitableFuture`` and attached to the specified event loop.

        Returns:
            :**Inside Trio**:

            If ``loop`` is None and Trio is running, returns an awaitable which can (only) be ``await``\ ed by the
            current Trio context, and is linked to the outcome of the invocant ``AwaitableFuture``.

            The only public method on the returned Trio-compatible awaitable is ``.cancel()``.

            Note:
                When the returned value or the invocant ``AwaitableFuture`` is cancelled, the returned Trio awaitable
                will be marked as `failed` (not cancelled, since ``asyncio.Future``\ s notion of cancellation is not
                present in Trio) with a :py:exc:`concurrent.futures.CancelledError` exception.

        Either return type, when awaited, produces the result, cancellation, or exception with which the invocant--
        its "parent" ``AwaitableFuture``--was completed.

        Cancelling either the returned awaitable or the invocant cancels the other.

        The returned future may not be new/unique; use :py:func:`asyncio.wrap_future` on the invocant
        ``AwaitableFuture`` (not on the result of this method) if your code requires a unique future.

        Note:
            The returned object does *not* support calls to ``set_result()`` or ``set_exception()``. Attempting to call
            either method will fail with an error. To :term:`complete` the returned future, either cancel it, or call
            :py:meth:`set_result`, :py:meth:`set_exception`, or :py:meth:`cancel` on the AwaitableFuture that originally
            called ``as_async_future()`` instead.

        """
        if loop is None:
            if TrioRuntime.in_task():  # TODO remove dot lookup
                return TrioAwaitableFuture(self, TrioRuntime.current_token())
            loop = asyncio.get_running_loop() if require_event_loop else asyncio.get_event_loop()
        elif require_event_loop and loop.is_closed():
            raise RuntimeError("Event loop is closed")
        return AsyncioAwaitableFuture(self, loop)

    def __await__(self):
        # If we're already done, __await__ can resolve without dealing with any loop machinery at all:
        if self.state.terminal:
            return self._await_finished()
        return self.as_async_future().__await__()

    def _await_finished(self):
        # In trio, waiters get result()'s concurrent.futures.CancelledError, as TrioAwaitableFuture's do
        if self.cancelled() and not TrioRuntime.in_task():
            # Since result() raises concurrent.futures.CancelledError, convert to asyncio.CancelledError here
            raise asyncio.CancelledError
        return self.result()
        yield  # Mark this method as a generator so that it can be returned from __await__

    def cancel(self) -> bool:
        """
        Attempts to cancel this future.

        Returns:
            True if the cancellation was received/accepted, False otherwise (e.g. if the future has already
            :term:`completed` or if it is an :py:class:`UncancellableAwaitableFuture`).
        """

        # Lock-free unless it's pending, as Executor.map() cancels every future once it has its result
        if self.state is self._Pending and self._cancel():
            return True
        return self.cancelled()

    def _cancel(self, even_running: bool = False) -> bool:
        # Running can become Cancelled, but only the fork handler wants that (see _after_fork_in_child()): so cancel()
        # rechecks under _condition, reentrant, as _transition() takes it too. Callbacks run without it.
        with self._condition:
            # It started, finished, or was cancelled, meanwhile
            if not (even_running or self.state is self._Pending) or not self._try_transition(self._Cancelled):
                return False
        self._invoke_callbacks()
        return True

    def _get_result(self, expect_success: bool, timeout: float | timedelta | None):
        try:
            match self._last_transition[1]:  # Rereads below can't tear: see the note above _Pending
                case self._Succeeded if expect_success:
                    return self._last_transition[2]
                case self._Succeeded:
                    return None
                case self._Failed if expect_success:
                    raise self._last_transition[2].with_traceback(self._exception_tb)
                case self._Failed:
                    return self._last_transition[2]
                case self._Cancelled:
                    raise concurrent.futures.CancelledError
            if timeout is not None:
                timeout = to_seconds(timeout, "timeout")  # Positive infinity becomes None, i.e. wait forever
            if self._blocking_checker is not None and (timeout is None or timeout > 0):  # Else it only polls
                self._blocking_checker.check(self)
            with self._condition:
                if not self._condition.wait_for(self.done, timeout):
                    raise TimeoutError
            return self._get_result(expect_success, None)
        finally:
            del self

    def result(self, timeout: float | timedelta | None = None) -> T:
        """
        Synchronously waits for this future's result, optionally with a timeout, like
        :py:meth:`concurrent.futures.Future.result` but with some additional behavior.

        If this future has not yet :term:`completed` when this method is called, one of several things happens:

        #. If timeout is less than or equal to zero, :py:obj:`TimeoutError` is raised.
        #. If any of the threads or event loops passed to the ``prevent_blocking_wait_within`` constructor parameter is
           the thread or event loop running in the caller of this method, :py:exc:`WouldBlock` is raised.
        #. Otherwise, waits for ``timeout`` seconds for this future to complete. If it succeeds, its result is returned.
           If it fails with an exception or is cancelled, that error is raised. If it doesn't complete in time,
           :py:obj:`TimeoutError` is raised.


        Args:
            timeout: How long to wait for this future to complete. Must be a floating point number of seconds, or a
                :py:class:`datetime.timedelta`, or None. If ``timeout`` is None or positive infinity, waits forever. If
                ``timeout`` is less than or equal to zero, this method runs in constant time.

        Raises:
            :py:obj:`TimeoutError`: if waiting for completion times out.

            :py:exc:`WouldBlock`: if this future is incomplete *and* blocking is not allowed (per the
                ``prevent_blocking_wait_within`` constructor parameter) on the calling event loop or thread *and*
                ``timeout`` is greater than zero.

            :py:obj:`concurrent.futures.CancelledError`: if this future is cancelled before or during this method.

            <Any BaseException from user code>: if this future was completed as failed via :py:meth:`set_exception`.

        Returns:
            The value with which this future was completed via :py:meth:`set_result` if it doesn't fail,
            isn't cancelled, and waiting for it to complete does not time out.
        """
        try:
            return self._get_result(True, timeout)
        finally:
            del self

    def exception(self, timeout: float | timedelta | None = None) -> BaseException | None:
        """
        Works just like :py:meth:`result`, but returns the exception with which this future was
        :term:`completed`, if any.

        Raises:
            :py:obj:`TimeoutError`: if waiting for completion times out.

            :py:exc:`WouldBlock`: if this future is incomplete  *and* blocking is not allowed (per the
                ``prevent_blocking_wait_within`` constructor parameter) on the calling event loop or thread *and*
                ``timeout`` is greater than zero.

            :py:obj:`concurrent.futures.CancelledError`: if this future is cancelled before or during this method.

        Returns:
            The value with which this future was completed via :py:meth:`set_exception` if it
            isn't cancelled, and waiting for it to complete does not time out. Returns None if this future is completed
            via :py:meth:`set_result` instead of :py:meth:`set_exception`.

        """
        try:
            return self._get_result(False, timeout)
        finally:
            del self

    def add_done_callback(
        self,
        fn: Callable[[Self], Any],
        *,
        run_in_forked_child: bool = False,
        raise_if_failed_immediately: bool = False,
    ) -> object:
        r"""
        Adds a callback which will be called when this future :term:`complete`\ s, and which is called immediately, here,
        if it already has. Like :py:meth:`concurrent.futures.Future.add_done_callback`, but with some additional
        behavior: :ref:`fork awareness <future_fork_safety>`, identifier return tokens, and improved exception semantics.

        Args:
            fn: The function to be called. Must accept one argument, which will always be the invocant.

                Warning:
                    In ``async_anywhere`` and in ordinary ``concurrent.futures`` code, done callbacks should follow the
                    below rules. If these rules are broken, unexpected and damaging behavior might occur, depending on
                    context:

                    - Done callbacks should not unduly block for more than a short, ideally constant, time.
                    - Done callbacks should make *zero* assumptions about which thread or event loop they will be called
                      from, and should assume that they can and will be called from unexpected contexts.
                    - Done callbacks should never rase a :py:obj:`BaseException` that isn't a :py:obj:`Exception`:
                      in ``concurrent.futures`` and in this code, doing so may abort and permanently orphan/never run
                      all other callbacks attached to a given future. Numerous stdlib components may malfunction after
                      e.g. :py:obj:`SystemExit` is unexpectedly raised from a done callback. In the author's
                      experience, :py:obj:`KeyboardInterrupt` delivery during done callback execution (a scenario
                      whose likelihood increases proportionally to the runtime duration of done callbacks in use) is
                      highly likely to (potentially permanently/interpreter-wide) corrupt ``concurrent.futures.Future``
                      and ``concurrent.futures.Executor`` states.


            run_in_forked_child: If True, this done callback will run in a child (or grandchild) process
                :py:func:`os.fork`\ ed off of the one that created this ``AwaitableFuture``. Depending on how this
                future is used across processes, and on the value of the ``cancel_pending_in_forked_child`` constructor
                parameter, this may cause a done callback to run more than once (which doesn't mean "twice"!).
                Defaults to False. See :ref:`future_fork_safety`.
            raise_if_failed_immediately: When done callbacks on ``AwaitableFuture``\ s and
                ``concurrent.futures.Future``\ s raise :py:obj:`Exception`\ s, those exceptions are not raised to
                any calling code and are logged to the console. If this parameter is True and ``add_done_callback`` is
                being called on an already :term:`completed` ``AwaitableFuture``, any errors raised by the supplied
                done callback will be raised, rather than logged. Defaults to False.

        Raises:
            :py:obj:`Exception`: if this future has completed *and* ``raise_if_failed_immediately=True`` *and* ``fn``
                raises an ``Exception`` when this method calls it.

            <Any BaseException from user code>: if this future has completed *and* ``fn`` raises a non-``Exception``
                ``BaseException`` when this method calls it.

        Returns:
            An opaque token which can be passed to :py:meth:`remove_done_callback` to remove ``fn`` from
            the future's scheduled callbacks.
        """
        token = _ForkAllowedDoneCallbackToken() if run_in_forked_child else _DoneCallbackToken()
        if not self._last_transition[1].terminal:  # Lock-free: a finished future stays finished, so fn runs below
            # Each await of a pending future runs this, so not a with-statement: see ConditionProtected
            condition = self._condition
            condition.acquire_value()
            try:
                if not self.state.terminal:
                    self._done_callbacks[token] = fn
                    return token
            finally:
                condition.release()
        try:
            fn(self)
        except Exception:
            if raise_if_failed_immediately:
                raise
            futures_logger().exception("exception calling callback for %r", self)
        return token

    def remove_done_callback(self, fn_or_token: Callable[[Self], Any] | object) -> int:
        r"""
        Unschedules a callback added via :py:meth:`add_done_callback` from the set of functions to be
        run when this future :term:`complete`\ s.

        Args:
            fn_or_token: If given the return value from an invocation of :py:meth:`add_done_callback`,
                the callback scheduled by that invocation will be removed, if it exists. If given a function/callable,
                *all* instances of that callable scheduled as done callbacks will be removed.

        Returns:
            A non-negative integer representing the number of callbacks removed.

            Note:
                If a positive value is returned by this function, it means that the specified callback *did not and
                will not* run. However, the converse isn't true: if this function returns 0, that might
                mean that the callback already ran; it might mean that the callback wasn't found; and it might mean
                that the callback is *about* to run, because this method races with the removal of callbacks that
                occurs when a future is completed.
        """

        if self._last_transition[1].terminal:
            return 0
        keep = []
        with self._condition:
            # Only while pending: once it's finished, _invoke_callbacks() takes them without _condition
            if self._last_transition[1].terminal:
                return 0
            if isinstance(fn_or_token, _DoneCallbackToken):
                # Keep the reference alive until we leave the condition, just in case a destructor runs that'd deadlock
                # with us (or, if it runs on this thread, corrupt state). The other path doesn't need this guard since
                # a strong reference to the function must have been supplied.
                keep.append(self._done_callbacks.pop(fn_or_token, None))
                return 0 if keep[0] is None else 1
            # `==`, not `is`: a bound method is a new object each time it's looked up
            tokens = [token for token, fn in self._done_callbacks.items() if fn == fn_or_token]
            for token in tokens:
                del self._done_callbacks[token]
            return len(tokens)

    # NB: named to match the method on concurrent.futures.Future, even though this class never calls into that
    # superclass's code, it's a useful belt-and-suspenders way to intercept any stdlib/other code that wants to call
    # _private methods on concurrent Futures (see also: AwaitableFuture._state).
    def _invoke_callbacks(self):
        # Not under _condition, so that a fork never leaves the copy of a pending future's held: see fork_safety
        registration = self._fork_registration
        registration.__callback__(registration)  # Its tracker's discard()
        callbacks, self._done_callbacks = self._done_callbacks, {}
        for fn in callbacks.values():
            try:
                fn(self)
            except Exception:
                futures_logger().exception("exception calling callback for %r", self)

    def _after_fork_in_child(self):
        # See fork_safety: the threads that waited in concurrent.futures.wait() aren't here. Its condition resets itself
        self._waiters.clear()
        callbacks = [k for k in self._done_callbacks.keys() if not isinstance(k, _ForkAllowedDoneCallbackToken)]
        for tok in callbacks:
            del self._done_callbacks[tok]
        if self.done():  # Finished on a thread that isn't here, which was yet to unregister it
            return None
        if self._cancel_pending_in_forked_child:  # Once every tracked object has reset: see register_fork_safety()
            return partial(self._cancel, even_running=True)
        return bool  # Pending still, so tracked still, for processes forked from this one

    def set_result(self, result: T):
        """
        Attempts to set the successful result of this future, :term:`completing` it and any futures derived from it.

        If the ``transform_result`` constructor parameter was passed, that function will be run on the supplied value
        before storing it. If that function raises an error, that error will be set on this future via
        :py:meth:`set_exception` and will then be raised to the caller.

        Args:
            result: The result value to store.

        Raises:
            :py:exc:`StateTrackerError`: if the future has already been completed elsewhere. Note that
                ``StateTrackerError`` subclasses :py:obj:`asyncio.InvalidStateError` and
                :py:obj:`concurrent.futures.InvalidStateError` for compatibility.

            <Any BaseException from user code>: If this future is not done *and* ``transform_result`` is set *and* the
                ``transform_result`` callable raises an error.

        Returns:
            Not meaningful/reserved for future use.
        """
        if self._transform_result is not None:
            try:
                result = self._transform_result(result)
            except BaseException as ex:
                self.set_exception(ex)
                del self, result  # So the traceback of what this raises, now its exception, holds neither
                raise
        self._transition(self._Succeeded, result)
        self._invoke_callbacks()

    def set_exception(self, exception: BaseException):
        r"""
        Works just like :py:meth:`set_result`, but stores an exception and :term:`complete`\ s this future as "failed
        with an error".

        Warning:
            Storing non-:py:obj:`Exception` :py:obj:`BaseException`\ s is dangerous and not recommended. This can
            cause problems, since many ``BaseException``\ s change interpreter behavior when they are raised (e.g.
            :py:obj:`asyncio.CancelledError` or :py:obj:`SystemExit`), and can, once stored, be raised from
            unexpected places in code that calls :py:meth:`result`.

        Args:
            exception: The exception to store.

        Raises:
            :py:exc:`StateTrackerError`: if the future has already been completed elsewhere. Note that
                ``StateTrackerError`` subclasses :py:obj:`asyncio.InvalidStateError` and
                :py:obj:`concurrent.futures.InvalidStateError` for compatibility.

        Returns:
            Not meaningful/reserved for future use.

        """
        # Raising an exception that already has a traceback adds that raise's frames to it, rather than replacing it.
        # Because of that, every raise from a failed future adds its frames to its one exception, forever.
        # A failed future awaited by many tasks, or polled or retried in a loop, ends up with a miles-long traceback
        # and a ton of memory bloat as a result. concurrent.futures.Future has this problem in the stdlib, though
        # asyncio.Future/Task do not.
        # To avoid that condition, we store and always re-raise from the original traceback that was recieved by
        # set_exception().
        with self._condition:  # Recursive lock, so _transition works within it
            if not self.state.terminal:
                self._exception_tb = exception.__traceback__
            self._transition(self._Failed, exception)
        self._invoke_callbacks()

    def raise_if_failed(self):
        """If this future was :term:`completed` with an error via :py:meth:`set_exception`, raise that error.

        If this future was cancelled, raise CancelledError.

        Otherwise, does nothing.
        """
        if (error := self.exception_or_none()) is not None:
            raise error.with_traceback(self._exception_tb)
        if self.state is self._Cancelled:
            raise concurrent.futures.CancelledError

    def set_result_if_not_done(self, result: T) -> bool:
        r"""If this future is not done, calls :py:meth:`set_result` with the supplied value.

        Args:
            result: See :py:meth:`set_result`.

        Returns:
            True if ``result`` was stored via ``set_result``. False if the future was :term:`completed` from elsewhere.

        Raises:
            <Any BaseException from user code>: Any exception raised by ``transform_result``, if it was passed to the constructor.


        """
        if self._last_transition[1].terminal:  # Lock-free, so cheaper than the raise below
            return False
        try:
            self.set_result(result)
            return True
        except concurrent.futures.InvalidStateError:
            return False
        except BaseException:
            del self, result  # As in set_result(): what that raised may be this future's exception
            raise

    def set_exception_if_not_done(self, exception: BaseException) -> bool:
        r"""If this future is not done, calls :py:meth:`set_exception` with the supplied value.

        Args:
            exception: See :py:meth:`set_exception`.

        Returns:
            True if ``exception`` was stored via ``set_exception``. False if the future was :term:`completed` from elsewhere.
        """
        if self._last_transition[1].terminal:
            return False
        try:
            self.set_exception(exception)
            return True
        except concurrent.futures.InvalidStateError:
            return False

    def exception_or_none(self) -> BaseException | None:
        """Returns this future's exception if it failed with an error.

        Returns None if the future is not done, was cancelled, or :term:`completed` without an exception.
        """
        return self._last_transition[2] if self._last_transition[1] is self._Failed else None

    def result_or_none(self) -> T | None:
        """Returns the result of this future if it is done.

        Returns None if the future is not done, failed, or was cancelled.

        Note:
            If your future can be successfully :term:`completed` with the value ``None``, this method is likely not
            useful (use :py:meth:`result()` with ``timeout=0`` and handle the error instead).
        """
        return self._last_transition[2] if self._last_transition[1] is self._Succeeded else None

    def done(self) -> bool:
        """Returns True if this future has :term:`completed`, False otherwise."""
        return self._last_transition[1].terminal

    def cancelled(self) -> bool:
        """Returns True if this future was :term:`completed` by being cancelled, False otherwise."""
        return self._last_transition[1] is self._Cancelled

    # See _state. Cancelling notifies concurrent.futures' waiters at once, so it's never just CANCELLED.
    _CF_STATES = {
        _Pending: PENDING,
        _Running: RUNNING,
        _Cancelled: CANCELLED_AND_NOTIFIED,
        _Succeeded: FINISHED,
        _Failed: FINISHED,
    }

    # For Executor API compliance
    @property
    def _state(self) -> str:
        # What concurrent.futures.wait() and as_completed() read, under _condition, on every future they're given
        return self._CF_STATES[self.state]

    # For Executor API compliance
    def running(self) -> bool:
        """
        Returns True if :py:meth:`set_running_or_notify_cancel` has started this future and it has not yet
        :term:`completed`, False otherwise.

        :meta private:

        Warning:
            This method exists to satisfy part of the concurrent.futures.Executor/as_completed/wait API and should
            generally **not** be called by user code.
        """
        # TODO warnings.warn users if called from elsewhere than c.f internal APIs?
        return self.state is self._Running

    # For Executor API compliance
    def set_running_or_notify_cancel(self) -> bool:
        """
        See :py:meth:`concurrent.futures.Future.set_running_or_notify_cancel`.

        Warning:
            This method exists to satisfy part of the concurrent.futures.Executor/as_completed/wait API and should
            generally **not** be called by user code.
        """
        # cancel() has notified concurrent.futures' waiters already: so this just returns False if cancelled, each time
        with self._condition:
            if self.cancelled():
                return False
            self._transition(self._Running)  # Raises StateTrackerError once it's running or finished
        return True


class UncancellableAwaitableFuture[T](AwaitableFuture[T]):
    r"""An :py:class:`AwaitableFuture` which ignores cancellation.

    :py:obj:`asyncio.Future`\ s can be :py:func:`asyncio.shield`\ ed to deflect cancellations, but
    :py:obj:`concurrent.futures.Future`\ s have no equivalent functionality. This class unifies that
    behavior: ``UncancellableAwaitableFuture``\ s behave as though ``asyncio.shield``\ ed
    when waited upon.

    Calling :py:meth:`cancel` on an ``UncancellableAwaitableFuture`` will return False and the future will not enter
    the cancelled state. Cancelling a future returned from ``UncancellableAwaitableFuture.as_async_future()`` cancels
    only that future, leaving the invocant alone.

    Note:
        ``UncancellableAwaitableFuture``\ 's behavior may cause unexpected side effects: code that calls ``.cancel()``
        on a future and then waits for it to complete (e.g. with :py:func:`concurrent.futures.wait`) will
        wait until the ``UncancellableAwaitableFuture`` is completed some other way. Cancelling a task that awaits it,
        directly or through a function like :py:func:`asyncio.gather`, ends that wait at once, but leaves
        the ``UncancellableAwaitableFuture`` un-completed.
    """

    __slots__ = ()

    def cancel(self) -> bool:
        """
        Refuses cancellation.

        Returns:
            True if this future was cancelled in a forked subprocess via the ``cancel_pending_in_forked_child``
            constructor parameter. False otherwise.
        """
        return self.cancelled()  # Only the fork handler cancels these, via _cancel(): see _after_fork_in_child()


__all__ = ["AwaitableFuture", "UncancellableAwaitableFuture"]
