from __future__ import annotations

import asyncio
import sys
from contextvars import Context
from contextlib import suppress
from inspect import isawaitable
from queue import SimpleQueue
from threading import Thread
from typing import TYPE_CHECKING, Awaitable, Callable

from async_anywhere.exceptions import EventLoopExecutorStopped
from async_anywhere.futures import AwaitableFuture

if TYPE_CHECKING:
    from async_anywhere.executors import EventLoopExecutor


class ExecutorThreadCall(AwaitableFuture):
    __slots__ = ("terminal", "job")

    def __init__(self, thread: Thread, terminal: bool, job: tuple):
        super().__init__(prevent_blocking_wait_within=[thread])
        self.terminal, self.job = terminal, job

    def run(self):
        func, args, kwargs = self.job
        self.job = ()
        try:
            self.set_result(func(*args, **kwargs))
        except BaseException as e:
            del func, args, kwargs
            self.set_exception(e)
            if self.terminal:
                raise


class ExecutorThread(Thread):
    """A daemon thread, which runs the calls given to it in order, until it has run one marked terminal.

    This thread and its queue-based work dispatch system are not used on the hot/submit path of the executor; this
    class only manages bootstrap/executor lifecycle phases, and is extracted into a separate file for code readability.

    Responsibilities:
    - Providing a uniform Context (regardless of sys.flags.thread_inherit_context) to the running thread without
      leaking references to it. thread_inherit_context is a confusing, unexpected, and failure-prone behavior switch
      whose default is in flux across python versions, so we avoid it.
    - Simple work queueing and dispatch, including: loop construction, main task wrapping, validation of the usability
      of the loop factory and main task factory.
    - Cleanup on failure of bootstrap phases.
    """

    def __init__(self, name: str):
        self._work: SimpleQueue[ExecutorThreadCall] = SimpleQueue()
        # On 3.14, threads can (depending on the value of thread_inherit_context) take a populated context kwarg. When
        # they do, that context reference lives as long as the thread object, which can cause unexpected reference
        # liveness, so zero it out to an unused empty context on pythons where that value is accepted.
        if sys.version_info >= (3, 14):
            super().__init__(name=name, daemon=True, context=Context())
        else:
            super().__init__(name=name, daemon=True)
        try:
            self.start()
        except BaseException:  # Opportunistic handling for e.g. Ctrl+C
            self.run_job(True, bool)
            raise

    def run_job[T, **P](
        self, terminal: bool, func: Callable[P, T], /, *args: P.args, **kwargs: P.kwargs
    ) -> AwaitableFuture[T]:
        future = ExecutorThreadCall(self, terminal, (func, args, kwargs))
        self._work.put(future)
        return future

    def run(self):
        """Runs each call in one new, empty Context, local to this method and thus GC'd when the thread ends.

        And a Thread keeps its constructor-defaulted "context=" Context for as long as its reference lives, which is
        problematic re: reference leaks.
        """
        context = Context()
        while True:
            job = self._work.get()
            context.run(job.run)
            if job.terminal:
                return

    @classmethod
    def make_loop(
        cls, executor: EventLoopExecutor, loop_factory: Callable[[], asyncio.AbstractEventLoop]
    ) -> tuple[asyncio.Task, asyncio.Future[Awaitable]]:
        from async_anywhere.executors import _current_executor  # Here, as that module imports this one

        # A call, for the executor's constructor: its main task, made on the loop this makes, and what that awaits. On
        # this thread, which a loop may bind itself to as it's made (as asyncio's Proactor does).
        loop = loop_factory()
        if not isinstance(loop, asyncio.AbstractEventLoop):
            raise TypeError(f"loop_factory must make a new event loop, not {loop!r}")
        if loop.is_running() or loop.is_closed():
            raise TypeError(f"loop_factory made a running or closed event loop: {loop!r}")
        _current_executor.set(executor)  # In this thread's context, which the main task copies
        try:
            returned = loop.create_future()

            async def main_task():  # Its first step, before any call's (no eager start), awaits what main returns
                awaitable = await returned
                executor._expiry.restart()  # As late as it can be: what was submitted before couldn't run till now
                await awaitable

            return loop.create_task(main_task()), returned
        except BaseException:
            loop.close()
            raise

    @classmethod
    def abandon(cls, made: AwaitableFuture[tuple[asyncio.Task, asyncio.Future[Awaitable]]] | None):
        # This thread's last call, once make_loop()'s has run (if it was queued): closing what that made, if anything
        if made is not None and made.exception() is None:
            unstarted, _ = made.result()
            loop = unstarted.get_loop()
            try:
                unstarted.cancel()  # So its coroutine closes without running, rather than warning it never ran
                # Run as it is, rather than awaited from a task the loop's task factory makes, which may be what failed
                with suppress(asyncio.CancelledError):
                    loop.run_until_complete(unstarted)
            finally:
                loop.close()

    @classmethod
    async def call_main(
        cls,
        executor: EventLoopExecutor,
        main: Callable[[EventLoopExecutor], Awaitable],
        returned: asyncio.Future[Awaitable],
    ):
        # Validate bizarre task-less edge cases early, since EventLoopExecutor._job() relies on a running task.
        if asyncio.current_task() is None:
            raise TypeError(
                "Invariant violation: asyncio.current_task() returned None in a task (known defective patterns using nest-asyncio may be present)"
            )
        awaitable = main(executor)
        if not isawaitable(awaitable):
            raise TypeError(f"main must return an awaitable, not {awaitable!r}")
        returned.set_result(awaitable)
        # Start the main task running, then step the loop once (more steps would wait on the main task's later steps,
        # which may block: the singleton's main does) to make sure it
        # doesn't immediately crash. Any errors we raise from the constructor here are best-effort (the main task could
        # always crash right after we construct), but the louder reporting is useful even given that.
        del returned
        await asyncio.sleep(0)

        if executor.state is not executor.Running:
            raise executor.last_transition[2].copy()
        if (task := executor._main_task).done():
            raise EventLoopExecutorStopped(
                "main task ended as its executor was made", None if task.cancelled() else task.exception()
            )
