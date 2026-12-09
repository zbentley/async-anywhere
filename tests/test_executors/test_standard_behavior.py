"""EventLoopExecutor as it runs: constructing workers, using them as executors, bridging functions, and how calls compare with
awaiting coroutines."""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import contextvars
import gc
import logging
import re
import sys
import threading
import time
import traceback
import weakref
from datetime import timedelta

import pytest

from async_anywhere._util.fork_safety import ForkSafeInstanceTracker
from async_anywhere.exceptions import CleanStop, StateTrackerError, EventLoopExecutorStopped, WouldBlock
from async_anywhere.executors import EventLoopExecutor
from async_anywhere.executors._thread import ExecutorThread
from async_anywhere.futures import AwaitableFuture
from tests.test_executors.utils import AWAITED_BY, BlocksLoop, Works, bridge, running, stop_begun

# Lifecycle


current = contextvars.ContextVar("current", default="unset")


class SeesContext(Works):
    async def _run(self):
        self.mark("seen", current.get())
        await self.runloop


async def test_run_doesnt_see_the_constructors_context():
    current.set("constructor's")
    async with running(SeesContext) as worker:
        assert await worker.reached("seen") == "unset"


@pytest.mark.parametrize("interrupt", [False, True])
async def test_state_callbacks_run_on_the_thread_that_changes_the_state(interrupt):
    async with running(Works) as worker:
        await worker.reached("_run")  # By when its state callbacks have been added: see Harness._parent()
        await worker.shutdown(wait=False, cancel_futures=interrupt)
        await worker.shutdown(wait=False, cancel_futures=True)  # Again, which changes nothing
        assert await worker.reached("stopped") == (False, worker.Stopping)  # This thread's, which stopped it
        assert await worker.reached("shutdown") == (True, worker.Shutdown, True)  # Once its loop has closed


async def test_executors_state_can_be_required_and_waited_for():
    async with running(Works) as worker:  # A harness: worker.worker is its EventLoopExecutor
        assert worker.require(worker.Running) is worker.worker
        assert await worker.wait_for_state(worker.Running, return_states=True) == (None, worker.Running, None)
        stopped = worker.wait_for_state(worker.Shutdown, return_states=True)
        call = worker.waits_for(release := AwaitableFuture())
        await worker.reached("waits_for")
        why = await stop_begun(worker)  # A drain, held up by the call
        assert type(why) is CleanStop
        assert worker.state is worker.Stopping and not stopped.done()
        with pytest.raises(StateTrackerError, match="Not in required state"):
            worker.require(worker.Running)
        release.set_result(None)
        await call
        assert await stopped == (worker.Stopping, worker.Shutdown, why)
        latest = worker.wait_for_state(worker.Stopping, worker.Shutdown, return_states=True)
        assert await latest == (worker.Stopping, worker.Shutdown, why)
        assert worker.require(worker.Running, worker.Shutdown) is worker.worker


@pytest.mark.parametrize(
    "kwargs, error, match",
    [
        (dict(idle_timeout="1"), TypeError, "^idle_timeout must be a number of seconds or a timedelta"),
        (dict(idle_timeout=0), ValueError, "^idle_timeout must be positive"),
        (dict(idle_timeout=float("nan")), ValueError, "^idle_timeout must be positive"),
        (dict(idle_timeout=timedelta(0)), ValueError, "^idle_timeout must be positive"),
        (dict(idle_timeout=timedelta(seconds=-1)), ValueError, "^idle_timeout must be positive"),
    ],
)
def test_arguments_are_checked_as_executors_are_constructed(kwargs, error, match):
    threads = set(threading.enumerate())
    with pytest.raises(error, match=match):
        EventLoopExecutor(**kwargs)
    assert set(threading.enumerate()) <= threads  # Raised before anything started


@pytest.fixture
def fails_as_made(request):
    """`with fails_as_made(Error, match=...) as logger:` expects constructing an executor with `logger` in the block to
    raise Error, then joins the executor's thread, named for `logger`, which ends as construction fails."""

    @contextlib.contextmanager
    def expecting(error: type[BaseException], match: str | None = None):
        logger = logging.getLogger(f"{__name__}.{request.node.name}")
        with pytest.raises(error, match=match):
            yield logger
        for thread in threading.enumerate():  # Ending without an unhandled error, which pytest would fail the test over
            if thread.name == logger.name:
                thread.join(5)
                assert not thread.is_alive()

    return expecting


@pytest.mark.parametrize("kwargs", [dict(main=3), dict(loop_factory=3)], ids=["main", "loop_factory"])
def test_what_cant_be_called_fails_as_its_called(kwargs, fails_as_made):
    with fails_as_made(TypeError, match="^'int' object is not callable$") as logger:  # Called on the executor's thread
        EventLoopExecutor(logger=logger, **kwargs)


@pytest.mark.parametrize(
    "loop_factory, match",
    [
        (lambda: "not a loop", "^loop_factory must make a new event loop"),
        (
            lambda: (loop := asyncio.new_event_loop()).close() or loop,
            "^loop_factory made a running or closed event loop",
        ),
    ],
    ids=["not a loop", "closed loop"],
)
def test_loop_factories_making_the_wrong_thing_fail_as_made(loop_factory, match, fails_as_made):
    with fails_as_made(TypeError, match=match) as logger:
        EventLoopExecutor(loop_factory=loop_factory, logger=logger)


def test_mains_returning_what_cant_be_awaited_fail_as_made(fails_as_made):
    with fails_as_made(TypeError, match="^main must return an awaitable, not None$") as logger:
        EventLoopExecutor(main=lambda worker: None, logger=logger)


def test_mains_waiting_on_their_own_calls_fail_as_made(fails_as_made):
    with fails_as_made(WouldBlock) as logger:  # Rather than deadlocking the executor's loop
        EventLoopExecutor(main=lambda worker: worker.submit(asyncio.sleep, 0).result(), logger=logger)


@pytest.mark.parametrize("raises", [False, True], ids=["returning", "raising"])
def test_mains_ending_as_theyre_first_awaited_fail_as_made(raises, fails_as_made):
    async def main(worker):
        if raises:
            raise ValueError("at once")

    with fails_as_made(EventLoopExecutorStopped, match="^main task ended as its executor was made$") as logger:
        try:
            EventLoopExecutor(main=main, logger=logger)
        except EventLoopExecutorStopped as raised:  # From what ended it, if anything
            assert isinstance(raised.__cause__, ValueError) if raises else raised.__cause__ is None
            raise


def test_mains_raising_as_theyre_called_are_logged_as_why_their_executors_stopped(fails_as_made, caplog):
    with fails_as_made(ZeroDivisionError) as logger:
        EventLoopExecutor(main=lambda worker: 1 / 0, logger=logger)
    [stopped] = [record for record in caplog.records if record.name == logger.name]
    assert stopped.levelno == logging.ERROR and isinstance(stopped.exc_info[1].__cause__, ZeroDivisionError)


@pytest.mark.filterwarnings("ignore:coroutine 'sleep' was never awaited:RuntimeWarning")
def test_mains_stopping_their_executors_as_theyre_called_fail_as_made(fails_as_made):
    def main(worker):
        worker.shutdown(wait=False)
        return asyncio.sleep(0)  # Never awaited, as the executor has stopped, so Python warns as it goes

    with fails_as_made(CleanStop) as logger:  # Stopped as it was made
        EventLoopExecutor(main=main, logger=logger)
    gc.collect()  # So Python warns here, where it's expected, rather than in a later test


async def test_main_can_be_a_call_on_the_executor_which_the_main_task_awaits():
    release, calls = AwaitableFuture(), []

    async def finds_its_executor():
        await release  # Past the constructor, which raises if the executor stops as it's made
        return EventLoopExecutor.current()

    def main(worker):  # Called as a job, which can make calls, though not wait for them
        calls.append(worker.submit(finds_its_executor))
        return calls[0]

    async with running(main=main) as worker:
        release.set_result(None)
        why = await worker.wait_for_state(worker.Shutdown)  # As the main task ended once the call did
    assert type(why) is CleanStop and "main task returned" in why.args[0]
    assert await calls[0] is worker


async def test_main_can_return_any_awaitable_which_the_main_task_awaits():
    made = AwaitableFuture()

    def main(worker):
        made.set_result(task := asyncio.get_running_loop().create_task(asyncio.sleep(3600)))
        return task

    async with running(main=main) as worker:
        task = await made
        assert worker._main_task is not task and not task.done()
        await worker.shutdown(wait=False)
    assert task.cancelled()  # As the main task awaiting it is, once the executor has stopped


class Fetcher:
    """Code using a worker, which bridges its own methods to it."""

    def __init__(self, worker: EventLoopExecutor):
        self.fetch = worker.bridge(self._fetch)

    async def _fetch(self, key):
        return key


async def test_functions_can_be_bridged_whenever():
    fetched = AwaitableFuture()

    async def parent_task(worker):
        fetched.set_result(await Fetcher(worker).fetch("at once"))  # Bridged, and called, as the worker starts
        await asyncio.Future()

    async with running(main=parent_task) as worker:
        assert await fetched == "at once"
        assert await Fetcher(worker).fetch("later") == "later"  # Once the worker is running
        await worker.shutdown(wait=False)
        refused = Fetcher(worker)  # Once it has stopped, which is allowed, though calls raise
        with pytest.raises(CleanStop):
            await refused.fetch("too late")


def test_executors_are_slotted():
    with running() as worker:
        assert vars(worker) == {}  # Executor's __dict__ (it has no __slots__) holds nothing
        assert type(vars(EventLoopExecutor)["_loop"]).__name__ == "member_descriptor" and worker._loop is worker._loop


def test_executors_are_frozen():
    with running() as worker:
        # Its own fields, what its bases keep, and anything else
        for name in ("logger", "_loop", "_last_transition", "_condition", "_waiters", "unknown"):
            with pytest.raises(AttributeError):
                setattr(worker, name, None)
            with pytest.raises(AttributeError):
                delattr(worker, name)
        worker.shutdown()  # Writing its state, which the freeze leaves to it
        assert worker.state is worker.Shutdown


async def test_the_parent_task_gets_the_executor_and_bridged_functions_just_their_callers_arguments():
    given = AwaitableFuture()

    async def parent_task(worker):
        given.set_result(worker)
        await asyncio.Future()

    async with running(main=parent_task) as worker:
        assert await given is worker
        assert worker._loop.is_running()  # Running the parent task, which has started

        @worker.bridge
        async def free(key):
            return worker.is_current_executor(), key

        assert await free("y") == (True, "y") and free.__name__ == "free"
        assert await asyncio.to_thread(lambda: free("z").result(1)) == (True, "z")


async def test_current_is_the_executor_whose_thread_runs_the_code():
    started = AwaitableFuture()

    async def parent_task(worker):
        started.set_result(EventLoopExecutor.current())
        await asyncio.Future()

    async def current_worker():
        return EventLoopExecutor.current()

    async with running(main=parent_task) as worker, running() as other:
        assert await started is worker and EventLoopExecutor.current() is None

        @worker.bridge
        async def nested():
            # Its context, copied to one of its loop's threads, and to the other worker's call: neither is in this one
            copied = await asyncio.to_thread(EventLoopExecutor.current)
            return await current_worker(), copied, await other.submit(current_worker)

        assert await nested() == (worker, None, other)


# As an executor


async def test_submit_runs_a_coroutine_function_with_its_arguments():
    async def echo(fn, *args, **kwargs):
        return fn, args, kwargs

    async with running() as worker:
        assert await worker.submit(echo, "f", 1, key="v") == ("f", (1,), {"key": "v"})
        assert await worker.submit(echo, fn="as a keyword") == (
            "as a keyword",
            (),
            {},
        )  # submit()'s own is positional-only


async def test_jobs_are_named_after_their_function():
    async def name():
        return asyncio.current_task().get_coro().__qualname__

    async with running() as worker:
        named = f"EventLoopExecutor._job[{name.__qualname__}]"
        assert await worker.submit(name) == named and await worker.bridge(name)() == named


def test_map_yields_results_in_order():
    async def after(seconds):
        await asyncio.sleep(seconds)
        return seconds

    with running() as worker:
        assert list(worker.map(after, [0.03, 0.01, 0.02])) == [0.03, 0.01, 0.02]  # Finishing in another order


class Sleeps(Works):
    async def sleeps(self, seconds):  # Not bridged: for map() to submit
        try:
            await asyncio.sleep(seconds)
        except asyncio.CancelledError:
            self.mark("cancelled")
            raise


def test_maps_timeout_cancels_calls_in_flight():
    with running(Sleeps) as worker:
        results = worker.map(worker.sleeps, [10], timeout=0.05)
        with pytest.raises(TimeoutError):
            next(results)
        worker.reached("cancelled").result(
            1
        )  # Unlike a thread pool's, a call's future can be cancelled once it's running


def test_with_shuts_the_executor_down_as_it_exits_letting_calls_finish():
    with EventLoopExecutor() as worker:
        assert isinstance(worker, concurrent.futures.Executor)
        call = worker.submit(asyncio.sleep, 0.05, "finished")
    assert worker.state is worker.Shutdown and call.result(0) == "finished"  # A drain


# Calls compared with coroutines


class Records(Works):
    def __init__(self):
        self.ran = []  # Before super().__init__(), which starts _run(): it might use this
        super().__init__()

    @bridge
    async def record(self, label):
        self.ran.append(label)
        self.mark(label)

    @bridge
    async def makes_but_never_awaits(self):
        self.record("in-loop")


async def test_calls_nobody_waits_on_run_all_the_same():
    # A coroutine never awaited would fail the test, as filterwarnings makes its RuntimeWarning an error
    async with running(Records) as worker:
        worker.record("from another thread")  # Dropped at once
        await worker.reached("from another thread")
        await worker.makes_but_never_awaits()
        await worker.reached("in-loop")
        assert worker.ran == ["from another thread", "in-loop"]


class Contexts(Works):
    @bridge
    async def swap(self, value, until: AwaitableFuture | None = None):
        if until:
            await until
        seen = current.get()
        current.set(value)
        return seen

    @bridge
    async def swap_in_loop(self):
        current.set("outer")
        seen = await self.swap("inner")  # On the worker's own thread, a copy all the same
        return seen, current.get()

    @bridge
    async def smuggle(self, until: AwaitableFuture):
        current.set("smuggler's")
        # Made on the worker's own thread, and returned to another unawaited, still running as it's waited on
        return self.swap("set by the job", until)


async def test_calls_made_on_the_executors_thread_can_be_waited_on_elsewhere():
    async with running(Contexts) as worker:
        smuggled = await worker.smuggle(release := AwaitableFuture())
        assert not smuggled.done()
        release.set_result(None)
        assert await smuggled == "smuggler's"  # Run in a task of its own, with a copy of its caller's context
        smuggled = await worker.smuggle(release := AwaitableFuture())
        waited = asyncio.ensure_future(asyncio.to_thread(smuggled.result, 1))  # From a thread with no loop
        release.set_result(None)
        assert await waited == "smuggler's"


class WaitsOnItself(Works):
    @bridge
    async def waits(self, method):
        return getattr(self.work(), method)(1)


@pytest.mark.parametrize("method", ["result", "exception"])
async def test_waiting_synchronously_on_the_executors_own_loop_is_an_error(method):
    async with running(WaitsOnItself) as worker:
        with pytest.raises(RuntimeError, match="would deadlock"):
            await worker.waits(method)


class WaitsOnItsStop(Works):
    @bridge
    async def stops(self):
        return self.shutdown(wait=False).result(1)  # Stopping only once the loop runs the stop, after this call


async def test_waiting_synchronously_on_a_stop_on_the_executors_own_loop_is_an_error():
    async with running(WaitsOnItsStop) as worker:
        with pytest.raises(RuntimeError, match="would deadlock"):
            await worker.stops()


class WaitsForItsState(Works):
    @bridge
    async def waits(self, kwargs):
        return self.wait_for_state(self.Shutdown, **kwargs).result(1)


@pytest.mark.parametrize("given", ["nothing", "loops", "threads", "any loop", "something else"])
async def test_waiting_synchronously_for_a_state_on_the_executors_own_loop_is_an_error_whatever_kwargs_say(given):
    other = asyncio.get_running_loop()  # The test's, never the worker's
    kwargs = {
        "nothing": {},
        "loops": {"prevent_blocking_wait_within": (other,)},
        "threads": {"prevent_blocking_wait_within": (threading.current_thread(),)},
        "any loop": {"prevent_blocking_wait_within": (AwaitableFuture.AnyEventLoop,)},
        "something else": {"cancel_pending_in_forked_child": True},
    }[given]
    async with running(WaitsForItsState) as worker:
        with pytest.raises(RuntimeError, match="would deadlock"):
            await worker.waits(kwargs)


async def test_an_executors_state_waits_refuse_blocking_waits_in_the_loops_given_too():
    here = (asyncio.get_running_loop(),)
    async with running(Works) as worker:
        with pytest.raises(RuntimeError, match="would deadlock"):
            worker.wait_for_state(worker.Shutdown, prevent_blocking_wait_within=here).result(1)
        with pytest.raises(TimeoutError):  # Off the worker's loop, nothing else raises WouldBlock by default
            worker.wait_for_state(worker.Shutdown).result(0)


@pytest.mark.parametrize("given", ["nothing", "loops", "any loop"])
async def test_blocking_waits_on_the_executors_thread_are_refused_outside_its_loop_too(given):
    # Where done callbacks run: a stop's, here, as run returning stops the worker once its loop has stopped running
    other = asyncio.get_running_loop()  # The test's, never the worker's
    kwargs = {
        "nothing": {},
        "loops": {"prevent_blocking_wait_within": (other,)},
        "any loop": {
            "prevent_blocking_wait_within": (AwaitableFuture.AnyEventLoop,)
        },  # Outside any loop, this alone never raises
    }[given]
    async with running(Works) as worker:
        call = worker.waits_for(AwaitableFuture())  # In flight, so pending until the stop interrupts it
        await worker.reached("waits_for")
        seen = AwaitableFuture()

        def waits(_):
            raised = []
            for future in worker.wait_for_state(worker.Shutdown, **kwargs), call:
                try:
                    future.result(1)
                except BaseException as error:
                    raised.append(type(error))
            seen.set_result((asyncio._get_running_loop(), raised))

        stopping = worker.wait_for_state(worker.Stopping)  # Held, as its waiter set holds it only weakly
        stopping.add_done_callback(waits)
        worker.runloop.set_result(None)
        assert await asyncio.wait_for(seen, 5) == (None, [WouldBlock, WouldBlock])


def test_a_finished_executors_futures_dont_keep_it_or_its_loop_alive():
    async def work():
        return "done"

    worker = EventLoopExecutor()
    futures = worker.submit(work), worker.wait_for_state(worker.Stopping), worker.shutdown()
    worker._thread.join()  # Past its last step, once its state has changed for the last time
    refs = weakref.ref(worker), weakref.ref(worker._loop)
    del worker
    gc.collect()
    assert [ref() for ref in refs] == [None, None] and futures[0].result(0) == "done"


async def test_calls_made_once_the_executor_has_stopped_are_refused_unrun():
    # Closed as submit() raises, not forgotten: a coroutine never awaited would fail the test
    async with running(Records) as worker:
        await worker.shutdown(wait=False)
        errors = []
        for label in "first", "second":
            with pytest.raises(CleanStop) as refused:
                await worker.record(label)
            errors.append(refused.value)
        assert worker.ran == []
        first, second = errors
        assert first is not second  # Copies: one shared exception would carry both raises' frames
        assert len(traceback.extract_tb(second.__traceback__)) == len(traceback.extract_tb(first.__traceback__))


class CleansUpWithACall(Works):
    async def _run(self):
        try:
            await self.runloop
        except asyncio.CancelledError:
            try:
                await self.work()
            except EventLoopExecutorStopped as refused:
                self.refused = refused
            raise


async def test_calls_on_the_executors_thread_are_refused_once_it_has_stopped_even_from_run():
    async with running(CleansUpWithACall) as worker:
        await worker.reached("_run")
        await worker.shutdown(wait=False)
        assert type(worker.refused) is CleanStop  # So _run()'s cleanup must use the client directly


@pytest.mark.parametrize("wait", ["result", "exception"])
async def test_giving_up_a_synchronous_wait_leaves_the_call_running(wait):
    async with running(Works) as worker:
        call = worker.waits_for(release := AwaitableFuture())
        with pytest.raises(TimeoutError):
            await asyncio.to_thread(getattr(call, wait), 0.05)
        release.set_result("finished")
        assert await asyncio.to_thread(call.result, 1) == "finished"


async def test_calls_can_be_had_as_asyncio_futures():
    async with running(Records) as worker:
        first, second = worker.record("first"), worker.record("second")
        done, _ = await asyncio.wait([asyncio.wrap_future(first), asyncio.wrap_future(second)])  # Takes only those
        assert len(done) == 2
        assert await first is None  # The same call, which ran once
        assert sorted(worker.ran) == ["first", "second"]


class AwaitsAsAsyncFuture(Works):
    @bridge
    async def via_async_future(self):
        return await self.work(0.01, "inner").as_async_future()  # On the worker's own loop


async def test_calls_async_futures_work_on_any_loop_the_executors_included():
    async with running(AwaitsAsAsyncFuture) as worker:
        first, second = worker.work(0.01, "first"), worker.work(0.01, "second")
        done, _ = await asyncio.wait(waiting := [first.as_async_future(), second.as_async_future()])
        assert done == set(waiting)
        assert [await first, await second] == ["first", "second"]
        assert await worker.via_async_future() == "inner"

        async def elsewhere():
            return await worker.work(0.01, "elsewhere").as_async_future()

        assert await asyncio.to_thread(asyncio.run, elsewhere()) == "elsewhere"


async def test_calls_see_a_copy_of_the_callers_context_as_made():
    async with running(Contexts) as worker:
        current.set("as made")
        call = worker.swap("set by the job")
        current.set("as waited on")
        assert await call == "as made"
        assert current.get() == "as waited on"  # The job's change didn't reach us
        assert await worker.swap_in_loop() == ("outer", "outer")


def test_waiting_on_a_call_from_several_threads_at_once_gives_each_its_result(scale):
    with running(Works) as worker:
        for _ in range(20 * scale):
            call, results = worker.waits_for(release := AwaitableFuture()), []

            def wait(call=call, results=results):
                results.append(call.result(10))

            threads = [threading.Thread(target=wait) for _ in range(8 * scale)]
            for thread in threads:
                thread.start()
            while len(call._condition._waiters) < len(threads):  # Released only once every thread is waiting
                time.sleep(0.001)
            release.set_result(result := object())
            for thread in threads:
                thread.join()
            assert results == [result] * len(threads)  # The same object for each


# Exceptions and cancellation


class RaisesCancelled(Works):
    @bridge
    async def raise_cancelled(self):
        raise asyncio.CancelledError("raised by the job")

    @bridge
    async def via_nested(self):
        return await self.raise_cancelled()


@pytest.mark.parametrize("method", ["raise_cancelled", "via_nested"])
async def test_cancelled_error_raised_by_a_job_cancels_its_call_as_it_would_its_task(method):
    async with running(RaisesCancelled) as worker:
        call = getattr(worker, method)()
        with pytest.raises(asyncio.CancelledError):
            await call
        assert call.cancelled() and asyncio.current_task().cancelling() == 0  # Raised, not a cancellation of this task
        with pytest.raises(concurrent.futures.CancelledError):  # Not asyncio's, as for any cancelled call
            call.result()


async def test_cancelling_a_jobs_task_cancels_its_call():
    async with running() as worker:

        @worker.bridge
        async def cancels_itself():
            asyncio.current_task().cancel()
            await asyncio.sleep(10)

        call = cancels_itself()
        with pytest.raises(asyncio.CancelledError):
            await call
        assert call.cancelled() and asyncio.current_task().cancelling() == 0


async def test_cancelling_a_jobs_task_as_it_returns_cancels_its_call():
    async with running() as worker:

        @worker.bridge
        async def cancels_itself():
            asyncio.current_task().cancel()
            return "dropped"  # Before the cancellation reaches it, so asyncio ends its task cancelled

        call = cancels_itself()
        with pytest.raises(asyncio.CancelledError):
            await call
        assert call.cancelled() and asyncio.current_task().cancelling() == 0


# Current job


async def test_cancelling_the_current_job_cancels_its_call_from_any_thread():
    async with running() as worker:

        @worker.bridge
        async def cancels_itself():
            await asyncio.to_thread(worker.current_job().cancel)
            await asyncio.sleep(10)

        call = cancels_itself()
        with pytest.raises(asyncio.CancelledError):
            await call
        assert call.cancelled()


async def test_current_job_is_a_calls_future_in_it_and_in_tasks_it_awaits():
    async with running() as worker:

        async def sees():
            await asyncio.sleep(0)
            return worker.current_job()

        @worker.bridge
        async def job():
            async with asyncio.TaskGroup() as group:
                grouped = group.create_task(sees())
            return [
                worker.current_job(),
                await asyncio.create_task(sees(), context=contextvars.Context()),  # Whatever context it runs in
                *await asyncio.gather(sees(), sees()),
                grouped.result(),
            ]

        call = job()
        assert [found is call for found in await call] == [True] + [AWAITED_BY] * 4  # Else None, from other tasks


async def test_current_job_is_none_outside_calls_and_what_they_await():
    async def main(worker):
        seen["main task"] = worker.current_job()
        await asyncio.get_running_loop().create_future()

    seen, later = {}, AwaitableFuture()
    async with running(main=main) as worker:

        @worker.bridge
        async def job():
            loop, release = asyncio.get_running_loop(), asyncio.Event()
            unawaited = loop.create_future()

            async def background():
                unawaited.set_result(worker.current_job())

            async def outlives():
                await release.wait()
                later.set_result(worker.current_job())

            asyncio.create_task(background())
            await asyncio.wait([asyncio.create_task(outlives())], timeout=0.01)  # Awaited, then left running
            seen["unawaited task"] = await unawaited
            seen["thread"] = await asyncio.to_thread(worker.current_job)
            return release

        release = await job()

        @worker.bridge
        async def releases():  # Once the call has finished
            release.set()

        await releases()
        seen["task the call awaited, after it finished"] = await later
        seen["outside the executor"] = worker.current_job()
        assert seen == dict.fromkeys(seen)


@pytest.mark.skipif(AWAITED_BY, reason="current_job() finds jobs from tasks they await from 3.14")
async def test_current_job_warns_before_3_14():
    async with running() as worker:
        with pytest.warns(RuntimeWarning, match=r"before Python 3\.14") as warned:  # Despite pyproject.toml's filter
            assert worker.current_job() is None
    assert warned[0].filename == __file__


async def test_current_job_is_a_calls_future_in_coroutines_it_awaits():
    async with running() as worker:

        async def deeper():
            await asyncio.sleep(0)
            return worker.current_job()  # Awaited, not made a task of: so in the job's own task, on any Python

        @worker.bridge
        async def job():
            return await deeper()

        call = job()
        assert await call is call


async def test_calls_cancelled_before_they_start_never_run():
    async with running(BlocksLoop) as worker:
        ran = []

        @worker.bridge
        async def record(label):
            ran.append(label)

        blocking = worker.blocks()
        await worker.reached("blocked")  # So the call can't start yet
        assert record("cancelled").cancel()
        worker.mark("release")
        await blocking
        await record("after")  # Queued behind the cancelled call
        assert ran == ["after"] and worker.log.saw(re.compile(r"Not starting \S+\.record: done already")).done()


def making_tasks_with(task_factory):
    """A loop_factory making the loop workers run on by default (asyncio's or uvloop's: see conftest.py), which then
    makes its tasks with task_factory."""

    def loop_factory():
        loop = EventLoopExecutor.__init__.__kwdefaults__["loop_factory"]()
        loop.set_task_factory(task_factory)
        return loop

    return loop_factory


async def test_calls_whose_tasks_cant_be_made_fail_with_why_and_never_run():
    refusing, ran = False, []  # Until the executor is made: main's call is a job too

    def refuse_jobs(loop, coro, **kwargs):
        if refusing and coro.__qualname__.startswith("EventLoopExecutor._job["):  # Its jobs': see submit()
            raise RuntimeError("refused")
        return asyncio.Task(coro, loop=loop, **kwargs)

    async with running(loop_factory=making_tasks_with(refuse_jobs)) as worker:
        refusing = True

        @worker.bridge
        async def record(label):
            ran.append(label)

        with pytest.raises(RuntimeError, match=r"^refused$"):
            await record("refused")
        refusing = False
        await record("made")
        refusing = True
        drained = record("refused as the executor drains")
        assert type(await worker.shutdown(wait=False)).__name__ == "CleanStop"  # Not left waiting for it forever
        with pytest.raises(RuntimeError, match=r"^refused$"):
            await drained
        assert ran == ["made"]


@pytest.mark.parametrize("refuses_later_tasks", [False, True], ids=["any loop", "refusing later tasks"])
def test_executors_failing_once_their_loops_are_made_leave_nothing_running(
    refuses_later_tasks, fails_as_made, monkeypatch
):
    loops = []

    def make_task(loop, coro, **kwargs):  # The main task, then maybe no other, as a broken task factory might
        if refuses_later_tasks and len(loops) > 0:
            coro.close()  # As Python warns about coroutines dropped unawaited
            raise RuntimeError("refused")
        loops.append(loop)
        return asyncio.Task(coro, loop=loop, **kwargs)

    def refuse(executor):
        raise RuntimeError("refused")

    monkeypatch.setattr(ForkSafeInstanceTracker, "register_fork_safety", refuse)  # Once its loop and main task are made
    with fails_as_made(RuntimeError, match="^refused$") as logger:
        EventLoopExecutor(loop_factory=making_tasks_with(make_task), logger=logger)
    assert loops[0].is_closed()  # Its main task never started, so warns of nothing


def test_executors_interrupted_as_they_start_running_their_loops_still_stop(fails_as_made, monkeypatch):
    run_job, interrupted = ExecutorThread.run_job, []

    def interrupted_once_running(thread, terminal, func, *args, **kwargs):
        future = run_job(thread, terminal, func, *args, **kwargs)
        if terminal and len(interrupted) == 0:  # The executor's loop, as the constructor has its thread run it
            interrupted.append(func)
            raise KeyboardInterrupt  # As Ctrl+C would, landing just after
        return future

    monkeypatch.setattr(ExecutorThread, "run_job", interrupted_once_running)
    with fails_as_made(KeyboardInterrupt) as logger:  # Its thread ending, rather than running its loop for good
        EventLoopExecutor(logger=logger)


def test_executors_on_loops_that_cant_make_tasks_fail_as_made(fails_as_made):
    def refuse(loop, coro, **kwargs):
        coro.close()  # As Python warns about coroutines dropped unawaited
        raise RuntimeError("refused")

    with fails_as_made(RuntimeError, match=r"^refused$") as logger:  # As the constructor makes its main task
        EventLoopExecutor(loop_factory=making_tasks_with(refuse), logger=logger)


async def test_calls_run_on_loops_with_asyncios_eager_task_factory(executor_loop):
    if executor_loop == "uvloop" and sys.version_info < (3, 14):  # Not in this package's hands
        pytest.skip("On 3.13, uvloop gives the factory eager_start for every task, the executor's own included")
    # Which before 3.14 can't take eager_start: see _ExecutorJob
    async with running(loop_factory=making_tasks_with(asyncio.eager_task_factory)) as worker:

        @worker.bridge
        async def job():
            return worker.current_job()

        call = job()
        assert await call is call


# Making the tasks asyncio.Task's pure-Python twin does, as nest_asyncio makes every task. Not an asyncio.Task, and
# on 3.14, not seen by asyncio.current_task()
python_task_loop_factory = making_tasks_with(
    lambda loop, coro, **kwargs: asyncio.tasks._PyTask(coro, loop=loop, **kwargs)
)


@pytest.mark.skipif(sys.version_info >= (3, 14), reason="asyncio.current_task() can't see them from 3.14")
async def test_calls_run_and_drain_as_ever_on_loops_making_pure_python_tasks():
    async with running(loop_factory=python_task_loop_factory) as worker:

        @worker.bridge
        async def finds_itself():
            await asyncio.sleep(0)
            return worker.current_job()

        call = finds_itself()
        assert await call is call
        assert type(await worker.shutdown(wait=False)).__name__ == "CleanStop"  # Its call gone: not left waiting on it


@pytest.mark.skipif(sys.version_info < (3, 14), reason="asyncio.current_task() sees them before 3.14")
def test_executors_on_loops_making_tasks_current_task_cant_see_fail_as_made(fails_as_made):
    # Raised in main's call, which the executor runs as its first job
    with fails_as_made(TypeError, match=r"asyncio\.current_task\(\) returned None in a task") as logger:
        EventLoopExecutor(loop_factory=python_task_loop_factory, logger=logger)


class FailsCleanup(Works):
    @bridge
    async def failing_cleanup(self):
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            raise ValueError("cleanup failed")


@pytest.mark.logs_asyncio_errors
async def test_cancelled_job_failing_in_cleanup_is_logged_as_in_asyncio(caplog):
    async with running(FailsCleanup) as worker:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(worker.failing_cleanup(), 0.1)
        await worker.shutdown(wait=False)  # A drain, so once the job has finished failing
    gc.collect()
    assert "exception was never retrieved" in caplog.text and "cleanup failed" in caplog.text
