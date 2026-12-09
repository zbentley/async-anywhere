"""How EventLoopExecutors stop: idle expiry, the parent task ending, interrupts, crashes, drains, shutdown(), and the teardown."""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import gc
import logging
import signal
import sys
import threading
import time
import traceback
from datetime import timedelta

import pytest

from async_anywhere.executors import EventLoopExecutor
from async_anywhere.executors._job import _ExecutorJob
from async_anywhere.exceptions import CleanStop, EventLoopExecutorStopped, JobCancelledByExecutorShutdown, WouldBlock
from async_anywhere.futures import AwaitableFuture
from tests.test_executors.utils import (
    TIMING_SENSITIVE,
    BlocksLoop,
    SlowStop,
    Tidy,
    Works,
    bridge,
    reason,
    running,
    settled,
    stop_begun,
    tracked,
)

# Expiry


IDLE = 0.05  # The idle timeout of the workers that expire


class Expiring(Works):
    idle_timeout = IDLE  # Expiring with calls in flight trips an invariant check, which asyncio logs, failing the test


class SlowCleanup(Expiring):
    async def _run(self):
        try:
            await self.runloop
        except asyncio.CancelledError:
            self.mark("cleaning up")
            # Longer than the idle timeout. Cancelling this again would cut it short.
            await asyncio.sleep(self.idle_timeout * 2.5)
            self.mark("cleaned up")
            raise


@pytest.mark.parametrize("idle_timeout", [IDLE, timedelta(seconds=IDLE)], ids=["seconds", "timedelta"])
async def test_expires_when_idle(idle_timeout):
    async with running(idle_timeout=idle_timeout) as worker:
        stopped = await worker.wait_for_state(worker.Shutdown)  # Of its own accord
        assert type(stopped) is CleanStop and stopped.args == ("(idle) expired",)


@TIMING_SENSITIVE
async def test_countdown_restarts_after_the_last_call():
    async with running(Expiring) as worker:
        await asyncio.sleep(IDLE / 2)
        called = time.time()  # The clock log records' times are on
        try:
            call = worker.work(IDLE)  # Outlasting the countdown as it stood when the call was made
        except CleanStop:  # This thread overslept past the countdown, as on an overloaded machine
            started, expired = worker.log.saw("Started").result(0), worker.log.saw("(idle) expired").result(0)
            assert expired.created - started.created > IDLE * 0.75  # Rather than the countdown being cut short
            pytest.skip("the worker expired before the call was made")
        await call
        expired = await worker.log.saw("(idle) expired")
        # The call, then the whole countdown again, rather than what was left of it
        assert IDLE * 1.75 < expired.created - called < IDLE * 4


class Held(Expiring):
    """Blocks its loop, synchronously, until the test has made its calls and marked "called": so its countdown can't
    end first, however long the test takes. Then for blocked_for seconds more."""

    blocked_for = 0

    async def _run(self):
        await asyncio.sleep(0)  # Its constructor waits for this first step, so the test can't mark "called" till then
        self.mark("blocking")
        self.reached("called").result(5)
        time.sleep(self.blocked_for)
        await self.runloop


async def test_calls_in_flight_hold_off_expiry():
    async with running(Held) as worker:
        short, long = worker.work(IDLE / 4), worker.work(IDLE * 3, "long")
        worker.mark("called")
        assert await short == "done"
        assert await long == "long"  # Not cut short by expiry, though the short call ended long before it
        await worker.reached("stopped")
        assert reason(worker) == "(idle) expired"


class BlockedAtFirst(Held):
    blocked_for = IDLE * 2  # Past the idle timeout


async def test_calls_made_before_expiry_hold_it_off_though_the_loop_is_blocked(executor_loop):
    async with running(BlockedAtFirst) as worker:
        await worker.reached("blocking")  # So the call is queued as the loop is blocked, not before that step ran
        call = worker.work()
        worker.mark("called")
        # Accepted, so it holds off the overdue countdown, though uvloop runs overdue timers before callbacks queued
        # while the loop was blocked
        assert await call == "done"
        await worker.reached("stopped")
        assert reason(worker) == "(idle) expired"
        # Only uvloop's countdown ends first, rather than asyncio's being cancelled as the call starts
        assert worker.log.saw("Not expiring: 1 jobs accepted").done() == (executor_loop == "uvloop")


async def test_nested_call_holds_off_expiry_until_the_outer_one_ends():
    async with running(Held) as worker:
        call = worker.nested(IDLE * 3)
        worker.mark("called")
        assert await call == "outer done"


class CallsFromRun(Expiring):
    async def _run(self):
        self.mark("result", await self.work(IDLE * 3, "from _run()"))
        await self.runloop


async def test_call_from_run_holds_off_expiry():
    async with running(CallsFromRun) as worker:
        assert await worker.reached("result") == "from _run()"
        await worker.reached("stopped")
        assert reason(worker) == "(idle) expired"


@TIMING_SENSITIVE
async def test_calls_during_expiry_cleanup_are_refused():
    async with running(SlowCleanup) as worker:
        await worker.reached("stopped")
        with pytest.raises(CleanStop, match=r"\(idle\) expired"):
            await worker.work()
        assert not worker.reached("cleaned up").done()  # Raised while _run() was still cleaning up
        await worker.shutdown(wait=False)
        assert worker.reached("cleaned up").done()


# The parent task ending


class StopsItself(Works):
    async def _run(self):
        await self.runloop
        await stop_begun(self, cancel_futures=True)


@pytest.mark.parametrize(
    "cls, end, kind, cause",
    [
        (Works, lambda runloop: runloop.set_result(None), CleanStop, type(None)),
        (Works, lambda runloop: runloop.set_exception(ValueError("boom")), EventLoopExecutorStopped, ValueError),
        (StopsItself, lambda runloop: runloop.set_result(None), EventLoopExecutorStopped, type(None)),
    ],
    ids=["returns", "raises", "stops itself"],
)
async def test_run_ending_stops_the_executor(cls, end, kind, cause):
    async with running(cls) as worker:
        call = worker.work(10)
        await worker.reached("work")
        end(worker.runloop)
        with pytest.raises(JobCancelledByExecutorShutdown) as raised:
            await call  # In flight as _run() ends, so interrupted
        stopped = await worker.wait_for_state(worker.Shutdown)  # Of its own accord
        assert type(stopped) is kind
        why = raised.value.__cause__  # Why the worker stopped, raised from what stopped it, if anything did
        assert type(why) is kind and why.args == stopped.args and type(why.__cause__) is cause


# Interrupts


async def test_interrupt_cancels_calls_once_and_tells_callers_why():
    async with running(Tidy) as worker:
        call = worker.tidy()
        await worker.reached("tidy")
        stopping = worker.shutdown(wait=False, cancel_futures=True)
        await worker.log.saw("Waiting for 1 jobs")  # Past whatever the worker does as the parent task ends
        worker.mark("release")
        stopped = await stopping
        assert type(stopped) is EventLoopExecutorStopped and stopped.__cause__ is None
        assert worker.reached("tidied").result_or_none() == 1  # Cancelled once: its cleanup wasn't cut short
        with pytest.raises(JobCancelledByExecutorShutdown) as raised:
            await call
        error = raised.value
        assert not isinstance(error, asyncio.CancelledError)  # Which asyncio would take for this task being cancelled
        assert "tidy" in [frame.name for frame in traceback.extract_tb(error.__traceback__)]  # Where it was cancelled
        why = error.__cause__
        assert type(why) is EventLoopExecutorStopped and why.args == stopped.args and why is not stopped  # A copy
        assert why.__cause__ is None and stopped.__cause__ is None


class RunAwaitsACall(Tidy):
    async def _run(self):
        async def waits(call):
            try:
                await call
            except BaseException as error:
                self.mark("raised", error)

        # Awaited by a task the interrupt doesn't cancel (unlike the parent task): so only the worker cancels the call
        waiter = asyncio.create_task(waits(self.tidy()))
        try:
            await self.runloop
        finally:
            await asyncio.wait([waiter])


async def test_calls_on_the_executors_thread_are_interrupted_like_any_other():
    async with running(RunAwaitsACall) as worker:
        worker.mark("release")  # Its cleanup need only happen
        await worker.reached("tidy")
        await worker.shutdown(wait=False, cancel_futures=True)
        assert worker.reached("tidied").result_or_none() == 1
        error = await worker.reached("raised")  # Interrupted, and told why
        assert (
            isinstance(error, concurrent.futures.CancelledError) and type(error.__cause__) is EventLoopExecutorStopped
        )
        assert not isinstance(error, asyncio.CancelledError)  # Not converted, as for other threads


class Supervises(Tidy):
    async def _run(self):
        async with asyncio.TaskGroup() as group:
            for _ in range(3):
                group.create_task(self.child())
            await self.runloop

    async def child(self):
        await self.tidy()  # So its cancellation, by _run()'s TaskGroup as it's interrupted, cancels the call too


class CancelsWhatItLeaves(Supervises):
    async def _run(self):
        # So cancelling this task cancels the call too, unless the worker already has
        left = asyncio.create_task(self.child())
        try:
            await self.runloop
        finally:
            left.cancel()
            await asyncio.sleep(0)  # Into the call's cleanup, which _run() doesn't wait for


@pytest.mark.parametrize("cls, calls", [(Supervises, 3), (CancelsWhatItLeaves, 1)], ids=["task group", "run cancels"])
def test_an_interrupt_cancels_calls_once_though_what_awaits_them_is_cancelled_too(cls, calls, scale):
    # Cancelled by the interrupt and again through what awaits them, calls cleaning up would be cut short
    with contextlib.ExitStack() as stack:
        workers = [stack.enter_context(running(cls)) for _ in range(10 * scale)]
        for worker in workers:
            worker.reached("tidy", calls).result(2)
        stops = [worker.shutdown(wait=False, cancel_futures=True) for worker in workers]
        for worker in workers:
            # What awaits the calls has been cancelled, passing that on to the calls' futures, which pass it on (or
            # not) to their jobs
            worker.log.saw("for its caller", calls).result(2)
            worker.mark("release")
        assert all(isinstance(stop.result(2), EventLoopExecutorStopped) for stop in stops)
    tidied = [worker.reached("tidied", n).result_or_none() for worker in workers for n in range(1, calls + 1)]
    assert tidied == [1] * calls * 10 * scale


class Exits(Works):
    @bridge
    async def exit(self):
        sys.exit(3)

    @bridge
    async def slow(self):
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            await asyncio.sleep(0.01)  # Within the teardown's 0.05s
            self.cleaned_up = True
            raise


@pytest.mark.logs_asyncio_errors  # As the crashing job's exception is never retrieved
async def test_a_crash_stops_the_executor_and_interrupts_calls_in_flight(caplog, thread_exceptions):
    async with running(Exits) as worker:
        slow = worker.slow()
        await worker.reached("slow")
        with pytest.raises(SystemExit) as exiting:
            worker.exit().result(2)  # Raised again in its caller, as awaiting it in-loop would
        with pytest.raises(concurrent.futures.CancelledError) as raised:
            await slow
        why = raised.value.__cause__
        assert type(why) is EventLoopExecutorStopped and type(why.__cause__) is SystemExit
        assert worker.cleaned_up  # Cancelled once, by the teardown
        await asyncio.to_thread(worker._thread.join, 1)
        frames = [frame.name for frame in traceback.extract_tb(exiting.value.__traceback__)]
        assert "exit" in frames and "_main" not in frames  # A copy, untouched by the worker raising the original
        assert (await worker.shutdown(wait=False)).args == why.args
    assert [type(error) for error in thread_exceptions()] == [SystemExit]  # Raised again on the worker's thread
    assert caplog.text.count("Stopping due to error") == 1


class RunCrashes(Exits):
    async def _run(self):
        await self.runloop
        raise KeyboardInterrupt


@pytest.mark.logs_asyncio_errors  # Likewise, for the parent task's
async def test_a_crash_in_run_stops_the_executor_and_interrupts_calls_in_flight(thread_exceptions):
    async with running(RunCrashes) as worker:
        call = worker.slow()
        await worker.reached("slow")
        worker.runloop.set_result(None)
        with pytest.raises(concurrent.futures.CancelledError) as raised:
            await call
        why = raised.value.__cause__
        assert type(why) is EventLoopExecutorStopped and type(why.__cause__) is KeyboardInterrupt
        assert worker.cleaned_up  # Cancelled once, by the teardown
    assert [type(error) for error in thread_exceptions()] == [KeyboardInterrupt]  # Raised again on its thread


@TIMING_SENSITIVE
async def test_interrupting_during_expiry_cleanup_cancels_run_again():
    async with running(SlowCleanup) as worker:
        # Not just "stopped", marked before expiry's interrupt cancels _run(): one landing before _run() saw that would
        # merge with it, as asyncio delivers a task's pending cancellations as one
        await worker.reached("cleaning up")
        stopped = await worker.shutdown(wait=False, cancel_futures=True)
        assert stopped.args == ("(idle) expired",) and worker.log.saw("Interrupted", 2).done()  # Expiry's, then this
        assert not worker.reached("cleaned up").done()  # Cut short


class Endures(Works):
    """Its _run() and calls carry on through their first cancellation, ending at their second."""

    def __init__(self):
        self.cancels = {"_run": 0, "call": 0}
        super().__init__()

    async def _run(self):
        await self.endure("_run")

    @bridge
    async def call(self):
        await self.endure("call")

    async def endure(self, who):
        while True:
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                self.cancels[who] += 1
                self.mark(f"{who} cancelled")
                if self.cancels[who] == 2:
                    raise


async def test_each_interrupting_stop_cancels_run_and_calls_again():
    async with running(Endures) as worker:
        call = worker.call()
        await worker.reached("call")
        await stop_begun(worker, cancel_futures=True)
        await worker.reached("_run cancelled")
        await worker.reached("call cancelled")
        await stop_begun(worker)  # Doesn't interrupt, so cancels nothing
        await settled(worker)  # By when any cancellation it sent has landed
        assert worker.cancels == {"_run": 1, "call": 1}
        await worker.shutdown(wait=False, cancel_futures=True)
        assert worker.cancels == {"_run": 2, "call": 2}
        with pytest.raises(concurrent.futures.CancelledError):
            await call


async def test_a_callers_cancellation_after_an_interrupt_doesnt_cancel_the_call_again():
    async with running(Tidy) as worker:
        call = worker.tidy()
        await worker.reached("tidy")
        await stop_begun(worker, cancel_futures=True)
        assert call.cancel()  # While it's cleaning up
        await worker.log.saw("Not cancelling EventLoopExecutor._job[Tidy.tidy] for its caller")
        worker.mark("release")
        await worker.shutdown(wait=False)
        assert worker.reached("tidied").result_or_none() == 1  # Not cut short


class SlowerCleanup(SlowCleanup):
    idle_timeout = IDLE * 4  # So that the stop comes first, though this thread is slow to make it (as on loaded CI)


@TIMING_SENSITIVE  # With interrupt, expiry stopping the worker first would have the stop cancel the cleanup again
@pytest.mark.parametrize("interrupt", [False, True])
async def test_stop_cleanup_outlasting_the_idle_timeout_isnt_cut_short(interrupt):
    async with running(SlowerCleanup) as worker:
        await worker.shutdown(wait=False, cancel_futures=interrupt)
        assert worker.reached("cleaned up").done()


class WithHelper(Tidy):
    async def _run(self):
        async with asyncio.TaskGroup() as group:
            group.create_task(self.tidies())


@pytest.mark.parametrize("interrupt", [False, True])
async def test_runs_own_tasks_are_left_to_it(interrupt):
    async with running(WithHelper) as worker:
        await worker.reached("tidies")
        stopping = worker.shutdown(wait=False, cancel_futures=interrupt)
        await worker.log.saw("Interrupted: cancelled 1 tasks")  # _run(), and nothing it started
        worker.mark("release")
        await stopping
        # Cancelled once, by _run()'s task group, and not again by the worker
        assert worker.reached("tidied").result_or_none() == 1


class Retries(Works):
    @bridge
    async def retry_forever(self):
        while True:
            try:
                async with asyncio.timeout(0.1):
                    try:
                        await asyncio.sleep(10)
                    except asyncio.CancelledError:
                        self.mark("timing out")
                        # Still inside the timeout, which is expiring, as the interrupt lands
                        await self.reached("release")
                        raise
            except TimeoutError:
                pass


async def test_interrupt_isnt_lost_to_a_timeout_inside_the_call():
    async with running(Retries) as worker:
        call = worker.retry_forever()
        await worker.reached("timing out")
        await stop_begun(worker, cancel_futures=True)  # Once it has begun, so has cancelled the call
        worker.mark("release")
        await asyncio.wait_for(worker.reached("shutdown"), 3)
        with pytest.raises(concurrent.futures.CancelledError):
            await call


# Drains


async def test_drain_refuses_new_calls_and_lets_calls_in_flight_finish():
    async with running(Works) as worker:
        call = worker.waits_for(release := AwaitableFuture())
        await worker.reached("waits_for")
        stopped = await asyncio.wait_for(stop_begun(worker), 1)  # Only until the stop began
        assert type(stopped) is CleanStop and stopped.args == ("(waiting for running jobs) manually stopped",)
        with pytest.raises(CleanStop):
            await worker.work()
        release.set_result("finished")
        assert await call == "finished"
        await worker.shutdown(wait=False)
        assert await worker.reached("shutdown") == (True, worker.Shutdown, True)


class CallsThenStops(Works):
    async def _run(self):
        await self.runloop  # Past the constructor, which raises if the executor stops as it's made
        self.call = self.work(0.01, "finished")
        await stop_begun(self)


async def test_calls_made_just_before_a_drain_finish(scale):
    for _ in range(10 * scale):
        async with running(Works) as worker:
            call = worker.work(0.01, "finished")
            stopped = await worker.shutdown(wait=False)  # Queued behind the call
            assert stopped.args == ("(waiting for running jobs) manually stopped",)
            assert await call == "finished"
    async with running(CallsThenStops) as worker:  # Likewise on the worker's own thread
        worker.runloop.set_result(None)
        await worker.reached("stopped")
        assert reason(worker) == "(waiting for running jobs) manually stopped"
        assert await worker.call == "finished"


async def test_calls_made_after_a_stop_are_refused_though_the_loop_is_blocked():
    async with running(BlocksLoop) as worker:
        blocking = worker.blocks()
        await worker.reached("blocked")
        worker.shutdown(wait=False)
        with pytest.raises(CleanStop):
            worker.work()  # Raised by the call itself, as the stop has begun though the loop hasn't run it
        worker.mark("release")
        await blocking


@pytest.mark.parametrize("interrupt", [False, True])
async def test_calls_accepted_before_a_stop_run_unless_it_interrupts_but_are_never_refused(interrupt):
    async with running(BlocksLoop) as worker:
        blocking = worker.blocks()
        await worker.reached("blocked")  # So the calls below are accepted, but can't start, before the stop
        calls = [worker.work(0, f"done {n}") for n in range(3)]
        stopped = await stop_begun(worker, cancel_futures=interrupt)
        worker.mark("release")
        assert await blocking is None  # Ended as the loop unblocked, before the interrupt reached it
        if interrupt:
            assert type(stopped) is EventLoopExecutorStopped and stopped.args == ("(tasks cancelled) manually stopped",)
            for call in calls:
                with pytest.raises(JobCancelledByExecutorShutdown) as raised:
                    await call
                assert type(raised.value.__cause__) is EventLoopExecutorStopped
            await worker.shutdown(wait=False)
            assert worker.log.saw("Not starting Works.work: interrupted", 3).done()
        else:
            assert stopped.args == ("(waiting for running jobs) manually stopped",)
            assert [await call for call in calls] == [f"done {n}" for n in range(3)]


async def test_draining_caller_gets_why_when_another_stop_finishes_the_executor(scale):
    for _ in range(10 * scale):
        async with running(Works) as worker:
            call = worker.work(5)
            await worker.reached("work")
            drain = asyncio.ensure_future(worker.shutdown(wait=False))
            stopped = await worker.shutdown(wait=False, cancel_futures=True)
            assert stopped.args == ("(waiting for running jobs) manually stopped",)  # The first stop's reason stands
            assert type(await drain) is CleanStop  # Not asyncio.CancelledError, though the teardown may cancel it
            with pytest.raises(concurrent.futures.CancelledError):
                await call


class ReturnsWhenStopped(Works):
    async def _run(self):
        await self.wait_for_state(
            self.Stopping
        )  # Returns as soon as the worker stops, rather than waiting to be cancelled


async def test_a_drain_outlasts_run_returning():
    async with running(ReturnsWhenStopped) as worker:
        call = worker.waits_for(release := AwaitableFuture())
        await worker.reached("waits_for")
        stopped = await stop_begun(worker)
        assert stopped.args == ("(waiting for running jobs) manually stopped",)
        await worker.reached("_run ended")
        release.set_result("finished")
        assert await call == "finished"  # Not interrupted, as _run() ended after the stop, not of its own accord


class RunCalls(Works):
    async def _run(self):
        self.call = self.work(0.1)
        await self.call
        await self.runloop


async def test_drain_ends_when_runs_own_call_does():
    async with running(RunCalls) as worker:
        await worker.reached("work")
        stopped = await asyncio.wait_for(worker.shutdown(wait=False), 2)
        assert stopped.args == ("(waiting for running jobs) manually stopped",)
        assert await worker.call == "done"  # Though the drain then cancelled _run(), which was awaiting it


class Spawner(Held):
    @bridge
    async def spawn(self, seconds):
        asyncio.get_running_loop().create_task(asyncio.sleep(seconds))


@TIMING_SENSITIVE
async def test_tasks_calls_leave_running_dont_hold_anything_up():
    async with running(Spawner) as worker:
        call = worker.spawn(10)
        worker.mark("called")
        await call
        returned = time.time()  # The clock log records' times are on
        expired = await worker.log.saw("(idle) expired")
        assert expired.created - returned < IDLE * 3  # Expired without waiting for that task


# shutdown()


class Stops(Works):
    @bridge
    async def stop_waiting(self):
        self.shutdown()  # wait=True, on the worker's own thread

    @bridge
    async def stop_interrupting(self):
        self.shutdown(wait=False, cancel_futures=True)
        await asyncio.sleep(10)

    @bridge
    async def drain_from_inside(self):
        stopped = await stop_begun(self)  # Once the stop has begun
        await asyncio.sleep(0)  # This call may still finish
        return stopped


async def test_shutdown_cant_wait_on_the_executors_own_thread():
    async with running(Stops) as worker:
        with pytest.raises(
            WouldBlock,
            match=r"Waiting for <bound method EventLoopExecutor\.shutdown .* would deadlock in <ExecutorThread",
        ):
            await worker.stop_waiting()
        assert worker.state is worker.Running


async def test_interrupting_from_inside_a_call_cancels_it_too():
    async with running(Stops) as worker:
        other = worker.work(10)
        await worker.reached("work")
        with pytest.raises(concurrent.futures.CancelledError):
            await worker.stop_interrupting()
        with pytest.raises(concurrent.futures.CancelledError):
            await other
        stopped = worker.wait_for_state(worker.Stopping, worker.Shutdown).result()
        assert type(stopped) is EventLoopExecutorStopped and stopped.__cause__ is None


async def test_draining_from_inside_a_call_returns_at_once_and_lets_calls_finish():
    async with running(Stops) as worker:
        other = worker.waits_for(release := AwaitableFuture())
        await worker.reached("waits_for")
        stopped = await worker.drain_from_inside()
        assert type(stopped) is CleanStop and stopped.args == ("(waiting for running jobs) manually stopped",)
        release.set_result("finished")  # Only now, so it was in flight throughout the drain
        assert await other == "finished"


@pytest.mark.parametrize("interrupt", [False, True])
async def test_shutdown_waits_for_the_executor_to_finish_then_returns_its_future(interrupt):
    async with running() as worker:  # With the default parent task
        # wait=True, which blocks: so on a plain thread
        shutdown = await asyncio.to_thread(worker.shutdown, cancel_futures=interrupt)
        assert worker.state is worker.Shutdown and shutdown.done()
        stopped = shutdown.result()
        assert type(stopped) is CleanStop and stopped.args == ("(idle) manually stopped",)


@TIMING_SENSITIVE
async def test_waiting_for_stop_doesnt_block_the_callers_loop():
    ticks = 0

    async def tick():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0.005)

    ticker = asyncio.ensure_future(tick())
    async with running(SlowStop) as worker:
        await worker.shutdown(wait=False)
    ticker.cancel()
    assert ticks > 10  # About 30, if never blocked


async def test_cancelling_a_call_cancels_its_job_though_a_callback_added_before_it_started_raises():
    async with running(BlocksLoop) as worker:
        blocking = worker.blocks()
        await worker.reached("blocked")  # So the call below isn't started, or given a task, till it's released
        call = worker.waits_for(AwaitableFuture())

        def interrupted(_):
            raise KeyboardInterrupt  # As Ctrl+C would, landing in it

        call.add_done_callback(interrupted)
        worker.mark("release")
        await blocking
        await worker.reached("waits_for")  # Started, with its task, since interrupted() was added
        with pytest.raises(KeyboardInterrupt):
            call.cancel()
        await asyncio.wait_for(worker.shutdown(wait=False), 2)  # A drain, which the call would hold up if not cancelled


@pytest.mark.skipif(not hasattr(signal, "pthread_kill"), reason="Interrupts the main thread with signal.pthread_kill()")
def test_an_executor_interrupted_as_its_made_closes_what_it_made():
    main, made = threading.main_thread().ident, []

    def interrupts_its_maker():  # Making its loop, which the constructor waits for
        made.append(threading.current_thread())
        signal.pthread_kill(main, signal.SIGINT)  # As Ctrl+C would, as the constructor waits
        time.sleep(0.1)
        made.append(loop := asyncio.new_event_loop())
        return loop

    before = tracked(EventLoopExecutor)
    with pytest.raises((KeyboardInterrupt, RuntimeError)) as raised:
        EventLoopExecutor(loop_factory=interrupts_its_maker)
    # Or as RuntimeError's context, if it landed as a wait let go of its lock: see async_anywhere._util.ConditionProtected.__enter__()
    assert KeyboardInterrupt in (type(raised.value), type(raised.value.__context__))
    assert len(tracked(EventLoopExecutor) - before) == 0  # Never whole, so never tracked
    made[0].join(2)
    [thread, loop] = made
    assert not thread.is_alive() and loop.is_closed()  # Rather than left running unreachable


async def test_a_call_from_a_handler_logging_the_stop_is_refused_rather_than_deadlocking():
    refused = []

    class CallsTheExecutor(logging.Handler):
        def emit(self, record):
            # Under the lock its transition holds: if that's not reentrant, this times out, rather than deadlocking
            if worker._condition.acquire(timeout=1):
                try:
                    worker.work()
                except CleanStop as error:
                    refused.append(error)
                finally:
                    worker._condition.__exit__(None, None, None)

    async with running(Works) as worker:
        worker.logger.addHandler(handler := CallsTheExecutor(logging.INFO))  # The stop's record alone
        try:
            stopped = await worker.shutdown(wait=False)
        finally:
            worker.logger.removeHandler(handler)
    assert [error.args for error in refused] == [stopped.args]


# Teardown


class LeavesWork(Works):
    def __init__(self):
        self.left = []
        super().__init__()

    @bridge
    async def leave(self, kind):
        async def polite():
            try:
                await asyncio.sleep(10)
            except asyncio.CancelledError:
                self.left.append("polite cancelled")
                raise

        async def stubborn():
            while True:
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.sleep(10)

        async def ticks():
            while True:
                yield
                await asyncio.sleep(0.01)

        async def consumer():
            try:
                async for _ in ticks():
                    pass
            finally:
                self.left.append("consumer cleaned up")

        loop = asyncio.get_running_loop()
        match kind:
            case "polite":
                loop.create_task(polite())
            case "stubborn":
                loop.create_task(stubborn())
            case "generator":
                loop.create_task(consumer())
            case "executor":
                loop.create_task(asyncio.to_thread(self.reached("release").result, 5))  # Long after the teardown
            case "suspended":

                async def generator():
                    try:
                        yield
                    finally:
                        self.left.append("generator closed")

                self.suspended = generator()
                await anext(self.suspended)  # Kept, so that only the loop's shutdown_asyncgens() closes it
        await asyncio.sleep(0)  # So what it left has started


@pytest.mark.parametrize(
    "kind, left",
    [
        ("polite", ["polite cancelled"]),
        ("generator", ["consumer cleaned up"]),
        ("suspended", ["generator closed"]),
        pytest.param("stubborn", [], marks=pytest.mark.logs_asyncio_errors),  # "Task was destroyed but it is pending!"
        pytest.param(
            "executor",
            [],
            # About the threads it abandoned
            marks=pytest.mark.filterwarnings("ignore:The executor did not finishing joining:RuntimeWarning"),
        ),
    ],
)
async def test_work_left_running_is_cancelled_then_abandoned(
    kind, left, caplog, request, executor_loop, thread_exceptions
):
    async with running(LeavesWork) as worker:
        await worker.leave(kind)
        started = time.monotonic()
        await worker.shutdown(wait=False)
        assert time.monotonic() - started < 0.5
        assert worker.left == left
        worker.mark("release")  # Ending what the executor's thread was left running
    if uvloop_executor := kind == "executor" and executor_loop == "uvloop":
        # uvloop's executor shutdown ignores its timeout, so is abandoned (as a stubborn task is) until the thread ends,
        # when it reports to its loop, though it has closed
        request.applymarker(pytest.mark.logs_asyncio_errors)
        for thread in threading.enumerate():
            if thread.name.endswith("(_do_shutdown)"):
                thread.join(2)
        assert [repr(error) for error in thread_exceptions()] == ["RuntimeError('Event loop is closed')"]
    gc.collect()
    assert ("Task was destroyed but it is pending" in caplog.text) == (kind == "stubborn" or uvloop_executor)


def test_submission_the_loop_never_runs_fails_instead_of_hanging(monkeypatch):
    late, finalize = [], EventLoopExecutor._finalize

    def finalize_late(worker):
        # After the loop has run for the last time, but before the worker fails what's pending: submitting as a call
        # made just before the stop, which the loop then never ran, would be. (Past bridge()'s calls raising once the
        # worker has stopped.) Only on the worker's own thread, as it finishes: not in a forked process, whose copy's loop
        # has closed.
        if worker.is_current_executor():
            with worker._condition as jobs:
                late.append(future := _ExecutorJob(prevent_blocking_wait_within=worker._blocking_checker))
                future._target = worker._job(asyncio.sleep, (0,), {}, future)  # As submit() sets it
                jobs.add(future)
                worker._loop.call_soon_threadsafe(future.start, worker._loop)
        finalize(worker)

    monkeypatch.setattr(EventLoopExecutor, "_finalize", finalize_late)
    with running() as worker:
        worker.shutdown(wait=False).result(2)
    with pytest.raises(JobCancelledByExecutorShutdown) as raised:  # Never started, so cancelled by the stop
        late[0].result(1)
    assert isinstance(raised.value.__cause__, CleanStop)
