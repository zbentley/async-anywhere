"""EventLoopExecutor.map() and SingletonEventLoopExecutor.map(): concurrent.futures.Executor.map(), as of Python 3.14,
but taking timedeltas, and able to wait for the jobs of the futures it cancels to end."""

from __future__ import annotations

import collections
import concurrent.futures
import weakref
from contextlib import suppress
from itertools import islice
from time import monotonic
from typing import TYPE_CHECKING, Any, Iterator

from async_anywhere._util import to_seconds

if TYPE_CHECKING:
    from async_anywhere.futures import AwaitableFuture


def result_or_cancel(future: AwaitableFuture, timeout: float | None, cancelled: list[AwaitableFuture]):
    # As concurrent.futures' own, for map_jobs(): a function, so its caller's frame never holds the future, nor its result
    try:
        return future.result(timeout)
    except BaseException:
        if not future.done() and future.cancel():
            cancelled.append(future)
        raise
    finally:
        del future


def map_jobs(executor, fn, iterables, timeout, buffersize, wait_for_cancelled_jobs) -> Iterator[Any]:
    # concurrent.futures.Executor.map() as of Python 3.14, buffersize included, but taking timedeltas, and able to wait
    # for the jobs of the futures it cancels to end. For EventLoopExecutor and SingletonEventLoopExecutor.
    if buffersize is not None and not isinstance(buffersize, int):
        raise TypeError("buffersize must be an integer or None")
    if buffersize is not None and buffersize < 1:
        raise ValueError("buffersize must be None or > 0")
    if timeout is not None and (timeout := to_seconds(timeout, "timeout")) is not None:
        end_time = timeout + monotonic()
    zipped_iterables = zip(*iterables)
    if buffersize:
        fs = collections.deque(executor.submit(fn, *args) for args in islice(zipped_iterables, buffersize))
    else:
        fs = [executor.submit(fn, *args) for args in zipped_iterables]
    executor_weakref = weakref.ref(executor)  # So the executor can be collected independently of the iterator

    def result_iterator():  # Yielding in a closure, so that the futures are submitted before the first value is wanted
        cancelled = []  # Those it cancels while pending: their jobs' code may be running still
        try:
            fs.reverse()  # To keep finishing order
            while len(fs) > 0:
                if buffersize and (submitter := executor_weakref()) and (args := next(zipped_iterables, None)):
                    fs.appendleft(submitter.submit(fn, *args))
                if timeout is None:
                    yield result_or_cancel(fs.pop(), None, cancelled)
                else:
                    yield result_or_cancel(fs.pop(), end_time - monotonic(), cancelled)
        finally:
            for future in fs:
                if not future.done() and future.cancel():
                    cancelled.append(future)
            if wait_for_cancelled_jobs:
                for future in cancelled:
                    with suppress(concurrent.futures.CancelledError):  # Through result()'s path: blocking checks apply
                        future.completed.exception()

    return result_iterator()
