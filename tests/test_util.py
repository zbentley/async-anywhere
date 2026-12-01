"""Tests for async_anywhere._util's helpers."""

from __future__ import annotations

import concurrent.futures
import gc
import os
import threading
import time
import weakref
from types import SimpleNamespace

import pytest

from async_anywhere._util import BlockingChecker, BlockingSentinel, ConditionProtected, fork_safety
from async_anywhere._util.fork_safety import ForkSafeInstanceTracker
from async_anywhere.exceptions import WouldBlock
from tests.test_executors.utils import forked


def locked(lock) -> bool:
    """RLock.locked(), which Python has only from 3.14: held by this thread, or by another, so not free to take."""
    if lock._is_owned():
        return True
    if lock.acquire(blocking=False):
        lock.release()
        return False
    return True


def interrupting(method):
    """Wraps method, raising KeyboardInterrupt (with what it returned) as it returns, as a signal handler can."""

    def interrupted(*args):
        raise KeyboardInterrupt(method(*args))

    return interrupted


def test_entering_lets_go_of_a_lock_taken_as_a_signal_handler_raises():
    protected = ConditionProtected(None)
    lock = protected._lock
    protected._lock = SimpleNamespace(acquire=interrupting(lock.acquire), release=lock.release)
    with pytest.raises(KeyboardInterrupt, match="True"), protected:  # So taken
        pass
    assert not locked(lock)


def test_entering_leaves_alone_a_lock_whose_wait_for_another_thread_is_interrupted():
    def interrupted():  # As acquire() is, waiting for the thread holding the lock
        raise KeyboardInterrupt

    protected = ConditionProtected(None)
    lock = protected._lock
    protected._lock = SimpleNamespace(acquire=interrupted, release=lock.release)
    with concurrent.futures.ThreadPoolExecutor(1) as elsewhere:
        elsewhere.submit(lock.acquire).result()
        with pytest.raises(KeyboardInterrupt), protected:
            pass
        assert elsewhere.submit(lock._recursion_count).result() == 1  # Still held there, once
        elsewhere.submit(lock.release).result()


def test_conditions_interrupted_as_wait_lets_go_still_raise_and_leave_their_locks_free():
    condition = ConditionProtected(None)
    lock = condition._lock
    condition._release_save = interrupting(lock._release_save)  # Interrupted as it returns, having let go
    # RuntimeError: from __exit__ letting go of what's let go already, with the KeyboardInterrupt as its context
    with pytest.raises((KeyboardInterrupt, RuntimeError)), condition:
        condition.wait()
    assert not locked(lock)


def test_condition_protected_has_every_field_threading_condition_sets():
    # Its __init__ sets some itself, rather than calling threading.Condition's, and it forwards the rest to its lock: so a
    # new one there must be added here
    condition = ConditionProtected(None)
    for name in vars(threading.Condition(threading.RLock())):
        assert name in vars(condition) or name in vars(ConditionProtected), name


def test_condition_protected_waits_with_its_lock_held_reentrantly():
    condition, woke = ConditionProtected(None), []

    def wait():
        with condition, condition:  # wait() must let go of both levels, so that notify() below can take the lock
            woke.append(condition.wait(5))
            woke.append(condition._lock._recursion_count())  # And take both back

    waiter = threading.Thread(target=wait)
    waiter.start()
    while len(condition._waiters) == 0:  # Until it's waiting
        time.sleep(0.001)
    with condition:
        assert condition._is_owned() and locked(condition._lock)
        condition.notify()
    waiter.join(5)
    assert woke == [True, 2] and not locked(condition._lock)


def test_condition_protected_holds_its_lock_while_entered():
    protected = ConditionProtected(value := [])
    with protected as entered, concurrent.futures.ThreadPoolExecutor(1) as elsewhere:
        assert entered is value
        assert not elsewhere.submit(protected.acquire, blocking=False).result()  # Other threads wait for it
        with protected as reentered:  # But not its own: it's recursive
            assert reentered is value
    assert not locked(protected._lock)


def test_condition_protected_releases_its_lock_as_errors_leave():
    protected = ConditionProtected(None)
    with pytest.raises(KeyError), protected:
        raise KeyError
    assert not locked(protected._lock)


def test_condition_protected_values_are_replaced_for_later_entries():
    protected = ConditionProtected(old := object())
    with protected as entered:
        new = object()
        assert protected.replace_value(new) is new
        assert entered is old
    with protected as entered:
        assert entered is new


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork()")
def test_a_forked_process_resets_conditions_other_threads_held_or_waited_on_but_not_its_own():
    held, waited_on, own = ConditionProtected("held"), ConditionProtected(None), ConditionProtected(None)
    holding, release = threading.Event(), threading.Event()

    def hold():
        with held:
            holding.set()
            release.wait(10)

    def wait():
        with waited_on:
            waited_on.wait(10)

    threads = [threading.Thread(target=hold), threading.Thread(target=wait)]
    for thread in threads:
        thread.start()
    holding.wait(2)
    while len(waited_on._waiters) == 0:  # Until wait() is waiting
        time.sleep(0.001)
    own.acquire()  # As a with block on the forking thread would, as the process forks
    with forked() as f:
        if f.child:
            with held as value:  # Rather than waiting for the lock, which a thread that isn't here holds
                assert value == "held"
            with waited_on:  # Reset as it's first used here, so as notify() would be
                assert len(waited_on._waiters) == 0  # Its thread isn't here: notify() mustn't count it
            with own:  # Reset too, on this thread
                pass
            assert own._is_owned()  # Still this thread's, so it lets go as usual
            own.release()
            assert not locked(own._lock)
    own.release()
    release.set()
    with waited_on:
        waited_on.notify_all()
    for thread in threads:
        thread.join(2)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork()")
def test_a_forked_process_resets_each_condition_once_though_threads_race_to_use_it_first():
    held = ConditionProtected(None)
    holding, release = threading.Event(), threading.Event()

    def hold():
        with held:
            holding.set()
            release.wait(10)

    holder = threading.Thread(target=hold)
    holder.start()
    holding.wait(2)
    with forked() as f:
        if f.child:
            resetting, waiting, entered = fork_safety.resetting, threading.Semaphore(0), threading.Event()

            def announced():  # What resets take, announcing each wait for it
                waiting.release()
                return resetting.acquire()

            fork_safety.resetting = SimpleNamespace(acquire=announced, release=resetting.release)

            def race():
                with held:
                    entered.set()

            resetting.acquire()  # So that the racer, finding the condition yet to be reset, waits to reset it
            racer = threading.Thread(target=race)
            racer.start()
            assert waiting.acquire(timeout=2)
            held.acquire()  # Resetting it first, on this thread
            resetting.release()
            assert not entered.wait(0.2)  # Its reset found the condition reset, so it waits for this thread to let go
            held.release()
            assert entered.wait(2)
            racer.join(2)
    release.set()
    holder.join(2)


# Resets in forked processes find who holds a condition's lock in its repr(), as an RLock gives that nowhere else: see
# ConditionProtected._reset_after_fork(). An interpreter that changes that repr must fail these, not reset silently


@pytest.mark.skipif(not hasattr(os, "register_at_fork"), reason="needs os.register_at_fork()")
def test_a_conditions_lock_names_the_thread_holding_it_in_its_repr():
    lock, holding, release, holder_ident = ConditionProtected(None)._lock, threading.Event(), threading.Event(), []
    here = threading.get_ident()
    assert f" owner={here} " not in repr(lock)  # Free
    with lock, lock:  # Reentrantly
        assert f" owner={here} " in repr(lock)
    assert f" owner={here} " not in repr(lock)

    def hold():
        with lock:
            holder_ident.append(threading.get_ident())
            holding.set()
            release.wait(10)

    holder = threading.Thread(target=hold)
    holder.start()
    holding.wait(2)
    try:
        assert f" owner={holder_ident[0]} " in repr(lock) and f" owner={here} " not in repr(lock)
    finally:
        release.set()
        holder.join(2)
    assert f" owner={holder_ident[0]} " not in repr(lock)


@pytest.mark.skipif(not hasattr(os, "register_at_fork"), reason="needs os.register_at_fork()")
def test_a_forked_process_finds_its_forking_thread_or_a_vanished_one_named_as_holding_a_lock_in_its_repr():
    mine, theirs = ConditionProtected(None)._lock, ConditionProtected(None)._lock
    holding, release, holder_ident = threading.Event(), threading.Event(), []

    def hold():
        with theirs:
            holder_ident.append(threading.get_ident())
            holding.set()
            release.wait(10)

    holder = threading.Thread(target=hold)
    holder.start()
    holding.wait(2)
    with mine:  # Held by this, the forking thread, as the process forks
        with forked() as f:
            if f.child:
                assert fork_safety.forked_by[-1] == threading.get_ident()
                assert f" owner={fork_safety.forked_by[-1]} " in repr(mine)
                assert f" owner={holder_ident[0]} " in repr(theirs)  # A thread that isn't here
                assert f" owner={fork_safety.forked_by[-1]} " not in repr(theirs)
    release.set()
    holder.join(2)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork()")
def test_a_forked_process_leaves_a_condition_to_its_forking_thread_though_another_thread_uses_it_first():
    condition, entered = ConditionProtected(None), threading.Event()

    def enter():
        with condition:
            entered.set()

    with condition:  # Held by this, the forking thread, as the process forks
        with forked() as f:
            if f.child:
                thread = threading.Thread(target=enter)
                thread.start()
                assert not entered.wait(0.2)  # Waiting for this thread, rather than resetting the lock under it
                condition.release()
                assert entered.wait(2)
                thread.join(2)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork()")
def test_a_forked_process_resets_a_condition_a_vanished_thread_held_though_a_thread_made_there_shares_its_ident():
    held, holding, release, entered = ConditionProtected(None), threading.Event(), threading.Event(), threading.Event()

    def hold():
        with held:  # As the process forks
            holding.set()
            release.wait(10)

    def enter():
        with held:  # Rather than waiting for the lock, which a thread that isn't here holds
            entered.set()

    holder = threading.Thread(target=hold)
    holder.start()
    holding.wait(2)
    with forked() as f:
        if f.child:
            # As _is_owned() says on a thread given the holder's ident: glibc reuses vanished threads' stacks, and so
            # their idents, for threads made in a forked process
            held._is_owned = lambda: True
            thread = threading.Thread(target=enter)
            thread.start()
            assert entered.wait(2)
            thread.join(2)
    release.set()
    holder.join(2)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork()")
def test_a_forked_process_wakes_its_forking_thread_waiting_on_a_condition_it_held_across_the_fork():
    condition = ConditionProtected(None)

    def wait():  # Waiting as the process forks: its waiter, copied into the child, is of a thread that isn't there
        with condition:
            condition.wait(10)

    def notify():
        time.sleep(0.1)  # Until the forking thread waits
        with condition:  # The first to take it here, as the forking thread waits
            condition.notify()

    waiter = threading.Thread(target=wait)
    waiter.start()
    while len(condition._waiters) == 0:  # Until wait() is waiting
        time.sleep(0.001)
    with condition:  # Held by this, the forking thread, as the process forks
        with forked() as f:
            if f.child:
                notifier = threading.Thread(target=notify)
                notifier.start()
                assert condition.wait(2)  # Woken: its waiter kept, and not the copied one, which notify() mustn't count
                notifier.join(2)
    with condition:
        condition.notify_all()
    waiter.join(2)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork()")
def test_a_twice_forked_process_resets_a_condition_held_as_the_first_fork_though_its_holders_ident_made_the_second():
    held, holding, release, holder_ident = ConditionProtected(None), threading.Event(), threading.Event(), []

    def hold():
        with held:  # As the process forks
            holder_ident.append(threading.get_ident())
            holding.set()
            release.wait(10)

    holder = threading.Thread(target=hold)
    holder.start()
    holding.wait(2)
    with forked() as f:
        if f.child:
            with forked() as grandchild:
                if grandchild.child:
                    # As if a thread made in the child, given the holder's ident (glibc reuses vanished threads'), had
                    # forked this process, nothing in the child having used the condition
                    fork_safety.forked_by = (*fork_safety.forked_by[:-1], holder_ident[0])
                    with held:  # Rather than waiting for the lock, which no thread here holds
                        pass
    release.set()
    holder.join(2)


def tracks(registration: weakref.ref) -> bool:
    """Whether fork_safety tracks what registration refers to: in the tracker whose discard() it calls back."""
    return registration in registration.__callback__.__self__


class Tracked:
    """Registered with fork_safety, its _after_fork_in_child() logging its name and returning what after(self) does."""

    def __init__(self, log: list, name: str, after):
        self.log, self.name, self.after = log, name, after
        self.registration = ForkSafeInstanceTracker.register_fork_safety(self)

    def _after_fork_in_child(self):
        self.log.append(self.name)
        return self.after(self)


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork()")
def test_a_forked_process_lets_go_of_what_resets_falsy_and_runs_what_the_rest_return_once_all_have_reset():
    log = []
    gone = Tracked(log, "gone", lambda _: None)
    stays = Tracked(log, "stays", lambda _: bool)
    runs = Tracked(log, "runs", lambda _: lambda: log.append(len(log)))  # Logging how many had reset as it ran
    assert all(tracks(tracked.registration) for tracked in (gone, stays, runs))
    with forked() as f:
        if f.child:
            assert sorted(log[:3]) == ["gone", "runs", "stays"] and log[3:] == [3]  # Run once each had reset
            assert not tracks(gone.registration) and tracks(stays.registration) and tracks(runs.registration)
            del log[:]
            with forked() as g:  # Forked from it, resetting what it tracks still
                if g.child:
                    assert sorted(log[:2]) == ["runs", "stays"] and log[2:] == [2]
    assert all(tracks(tracked.registration) for tracked in (gone, stays, runs)) and len(log) == 0  # Here, as they were


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork()")
def test_a_forked_process_resets_every_tracked_object_though_resets_free_others_as_they_go():
    log = []
    # Each holder frees what it holds, if it resets first: tracked by the same tracker, as made on this thread
    holders = [Tracked(log, "holder", lambda self: setattr(self, "held", None) or bool) for _ in range(100)]
    for holder in holders:
        holder.held = Tracked([], "held", lambda _: bool)
        assert holder.held.registration.__callback__ is holder.registration.__callback__
    held = [weakref.ref(holder.held) for holder in holders]
    with forked() as f:
        if f.child:
            assert log == ["holder"] * 100  # Every one, though their tracker shrank as they reset
            assert all(registration() is None for registration in held)
            assert all(tracks(holder.registration) for holder in holders)
    assert all(registration() is not None for registration in held)


def test_blocking_checkers_and_their_copies_dont_share_later_adds():
    here = threading.current_thread()
    checker = BlockingChecker()
    copied = checker.copy(add=[BlockingSentinel.AnyEventLoop])  # Outside any loop, here: so check() passes
    checker.add(here)
    copied.check("future")
    with pytest.raises(WouldBlock, match="'future' would deadlock"):
        checker.check("future")
    copied.add(here)
    with pytest.raises(WouldBlock):
        copied.check("future")


def test_blocking_checkers_let_go_of_what_has_gone_as_they_add():
    checker = BlockingChecker([gone := threading.Thread(target=print)])
    del gone
    gc.collect()
    checker.check("future")  # Passes, once it's gone
    checker.add(here := threading.current_thread())
    assert checker._environments == (weakref.ref(here),)
