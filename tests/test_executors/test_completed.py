"""A job future's completed: waiting for its job's code to end, and seeing what it ended with, however its future ended.
Its future's cancellation stays fire-and-forget: completed is what waits, running as a concurrent.futures.Future would
be until its job's code ends."""

from __future__ import annotations

import asyncio
import concurrent.futures
import threading
import traceback
from datetime import timedelta

import pytest

from async_anywhere.exceptions import JobCancelledByExecutorShutdown, WouldBlock
from async_anywhere.futures import AwaitableFuture
from tests.test_executors.utils import BlocksLoop, Tidy, Works, bridge, running, settled, stop_begun


class EndsAs(Tidy):
    @bridge
    async def ends_as(self, outcome):
        # Cancelled, it cleans up (awaiting "release"), then returns outcome, or raises it if it's an exception
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            await self.reached("release")
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome


async def test_completed_ends_with_its_uncancelled_jobs_result():
    async with running(Works) as worker:
        call = worker.waits_for(release := AwaitableFuture())
        await worker.reached("waits_for")
        view = call.completed
        assert view is not call and call.completed is view and not view.done() and view.running() and call.running()
        release.set_result("finished")
        assert await view == "finished" and await call == "finished"
        assert call.completed is view  # The same, once made
        ended = worker.work()
        assert await ended == "done" and ended.completed is ended  # Its code ended as it did: nothing else to wait for


async def test_completed_raises_its_failed_jobs_error():
    async with running(Works) as worker:
        call = worker.waits_for(release := AwaitableFuture())
        await worker.reached("waits_for")
        view = call.completed
        release.set_exception(KeyError("failed"))
        with pytest.raises(KeyError):
            await view
        assert view.exception() is call.exception()


# Each cancel, and what it returns: completed's own is False, as a running concurrent.futures.Future's is, but its job
# is cancelled all the same
CANCELS = {
    "its future": (lambda call: call.cancel(), True),
    "its completed": (lambda call: call.completed.cancel(), False),
    "its future's asyncio future": (lambda call: call.as_async_future().cancel(), True),
    "its completed's asyncio future": (lambda call: call.completed.as_async_future().cancel(), True),
}


@pytest.mark.parametrize(("cancel", "returns"), CANCELS.values(), ids=CANCELS.keys())
async def test_cancelling_any_of_a_jobs_futures_cancels_it_once_and_completed_waits_for_its_code(cancel, returns):
    async with running(Tidy) as worker:
        call = worker.tidy()
        await worker.reached("tidies")
        view = call.completed
        assert cancel(call) is returns and call.cancelled() and call.done()  # At once, fire-and-forget, as ever
        with pytest.raises(asyncio.CancelledError):
            await call
        assert view.running() and not view.done() and not view.cancelled()  # Its job is cleaning up still
        worker.mark("release")
        with pytest.raises(asyncio.CancelledError):
            await view
        assert view.cancelled() and worker.reached("tidied").result_or_none() == 1  # Cleaned up, cancelled once


@pytest.mark.logs_asyncio_errors  # As its job's task, raising after its future was cancelled, logs that error
@pytest.mark.parametrize("outcome", ["kept", KeyError("late")], ids=["returns", "raises"])
async def test_completed_ends_as_its_jobs_code_did_after_its_future_was_cancelled(outcome):
    async with running(EndsAs) as worker:
        call = worker.ends_as(outcome)
        await worker.reached("ends_as")
        view = call.completed
        call.cancel()
        worker.mark("release")
        if isinstance(outcome, BaseException):
            with pytest.raises(KeyError):
                await view
            assert view.exception() is outcome
        else:
            assert await view == "kept"  # As an asyncio Task that swallowed its cancellation would
        assert call.cancelled()


async def test_a_stops_cancel_ends_a_jobs_future_at_once_and_completed_as_its_code_ends():
    async with running(Tidy) as worker:
        call = worker.tidy()
        await worker.reached("tidies")
        view = call.completed
        await stop_begun(worker, cancel_futures=True)
        await settled(worker)  # By when the interrupt has cancelled it
        with pytest.raises(JobCancelledByExecutorShutdown):  # Its reason, not asyncio's own CancelledError
            await call
        assert call.cancelled() and not view.done()
        worker.mark("release")
        with pytest.raises(JobCancelledByExecutorShutdown) as ended:
            await view
        frames = [frame.name for frame in traceback.extract_tb(ended.value.__traceback__)]
        assert view.cancelled() and "tidies" in frames  # Where it was cancelled


async def test_cancelling_a_queued_job_completes_completed_at_once_though_the_loop_is_blocked():
    async with running(BlocksLoop) as worker:
        blocking = worker.blocks()
        await worker.reached("blocked")  # So the call below is queued, its job not started
        call = worker.work(0, "never")
        view = call.completed
        assert call.cancel() and view.cancelled()  # Its job's code will never run, so this needn't wait for the loop
        assert call.completed is view
        worker.mark("release")
        await blocking
        await settled(worker)
        assert not worker.reached("work").done()  # Never started


def test_completed_always_settles_as_cancels_race_jobs_starting_and_ending(scale):
    with running(Works) as worker:
        for _ in range(300 * scale):
            call, barrier = worker.work(), threading.Barrier(2)

            def cancel(call=call, barrier=barrier):
                barrier.wait()
                call.cancel()

            canceller = threading.Thread(target=cancel)
            canceller.start()
            barrier.wait()
            view = call.completed
            canceller.join()
            try:
                assert view.result(2) == "done"  # The job won
            except concurrent.futures.CancelledError:
                assert call.cancelled()  # Or the cancel did: either way, settled


async def test_waiting_on_completed_times_out_while_its_jobs_code_runs():
    async with running(Tidy) as worker:
        call = worker.tidy()
        await worker.reached("tidies")
        call.cancel()
        with pytest.raises(TimeoutError):
            call.completed.result(timeout=timedelta(milliseconds=10))
        worker.mark("release")
        assert await worker.reached("tidied") == 1


async def times_out(awaitable):
    async with asyncio.timeout(0.05):
        await awaitable


GIVE_UPS = {"asyncio.timeout": times_out, "asyncio.wait_for": lambda awaitable: asyncio.wait_for(awaitable, 0.05)}


@pytest.mark.parametrize("give_up", GIVE_UPS.values(), ids=GIVE_UPS.keys())
async def test_giving_up_on_completed_cancels_its_job_once_and_leaves_nothing_waiting(give_up):
    async with running(Tidy) as worker:
        call = worker.tidy()
        await worker.reached("tidies")
        with pytest.raises(TimeoutError):
            await give_up(call.completed)
        view = call.completed
        assert call.cancelled() and not view.done() and len(view._done_callbacks) == 0
        worker.mark("release")
        assert await worker.reached("tidied") == 1


async def test_concurrent_futures_waits_for_completed_until_its_jobs_code_ends():
    async with running(Tidy) as worker:
        call = worker.tidy()
        await worker.reached("tidies")
        call.cancel()
        view = call.completed
        done, pending = await asyncio.to_thread(concurrent.futures.wait, [call, view], 0.05)
        assert done == {call} and pending == {view}
        worker.mark("release")
        done, _ = await asyncio.to_thread(concurrent.futures.wait, [view], 5)
        assert done == {view} and view.cancelled()


async def test_waiting_on_completed_on_the_workers_own_thread_raises_would_block():
    async with running(Works) as worker:
        call = worker.waits_for(release := AwaitableFuture())
        await worker.reached("waits_for")

        @worker.bridge
        async def waits_on(view):
            with pytest.raises(WouldBlock):
                view.result()
            return "raised"

        assert await waits_on(call.completed) == "raised"
        release.set_result(None)


async def test_completed_cant_be_set():
    async with running(Works) as worker:
        call = worker.waits_for(release := AwaitableFuture())
        await worker.reached("waits_for")
        view = call.completed
        for set_it in (
            lambda: view.set_result(None),
            lambda: view.set_exception(KeyError()),
            lambda: view.set_result_if_not_done(None),
            lambda: call.set_result(None),  # Nor can its job's future be, but by its executor
            lambda: call.set_exception(KeyError()),
            lambda: call.set_exception_if_not_done(KeyError()),
        ):
            with pytest.raises(RuntimeError):
                set_it()
        release.set_result("finished")
        assert await view == "finished"


@pytest.mark.logs_asyncio_errors  # As its job's task, ending after its future was cancelled, can't report its result
async def test_concurrent_futures_waiters_hear_of_a_job_future_once_however_its_code_then_ends():
    async with running(EndsAs) as worker:
        call = worker.ends_as("kept")
        await worker.reached("ends_as")
        waiter = concurrent.futures._base._AllCompletedWaiter(1, stop_on_exception=False)
        with call._condition:  # As concurrent.futures.wait() adds its waiters
            call._waiters.append(waiter)
        call.cancel()
        worker.mark("release")
        assert await call.completed == "kept"
        assert waiter.finished_futures == [call] and call._state == concurrent.futures._base.CANCELLED_AND_NOTIFIED


# map()


def test_maps_timeout_leaves_the_jobs_it_cancels_running_by_default():
    with running(Tidy) as worker:
        results = worker.map(lambda _: worker.tidies(), [0], timeout=0.05)
        with pytest.raises(TimeoutError):
            next(results)
        assert not worker.reached("tidied").done()  # Its cleanup awaits release still
        worker.mark("release")
        assert worker.reached("tidied").result(5) == 1


def test_maps_timeout_can_wait_for_the_jobs_it_cancels():
    with running(Tidy) as worker:
        threading.Timer(0.2, worker.mark, args=("release",)).start()  # After map's timeout, while it waits
        results = worker.map(lambda _: worker.tidies(), [0], timeout=0.05, wait_for_cancelled_jobs=True)
        with pytest.raises(TimeoutError):
            next(results)
        assert worker.reached("tidied").done()


def test_maps_error_can_wait_for_the_jobs_it_cancels():
    with running(Tidy) as worker:
        threading.Timer(0.2, worker.mark, args=("release",)).start()

        async def item(i):
            if i == 0:
                await worker.reached("tidies")  # So the other has started
                raise KeyError
            await worker.tidies()

        results = worker.map(item, [0, 1], wait_for_cancelled_jobs=True)
        with pytest.raises(KeyError):
            next(results)
        assert worker.reached("tidied").done()


def test_closing_maps_results_can_wait_for_the_jobs_it_cancels():
    with running(Tidy) as worker:
        threading.Timer(0.2, worker.mark, args=("release",)).start()

        async def item(i):
            if i == 0:
                return "first"
            await worker.tidies()

        results = worker.map(item, [0, 1], buffersize=1, wait_for_cancelled_jobs=True)
        assert next(results) == "first"  # Submitting the other, as buffersize allows
        worker.reached("tidies").result(5)
        results.close()
        assert worker.reached("tidied").done()
