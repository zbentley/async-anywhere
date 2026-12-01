from __future__ import annotations

import os
import threading
from threading import get_native_id
from typing import ClassVar, final, Protocol, Callable, Any
from weakref import ReferenceType

from async_anywhere import _util  # The package, mid-import as it imports this: its UNLOCKED is read once it's done

# How many forks lie between the process that imported this module and this one. Objects with state a fork can leave
# stale record it as they're made, and reset as each is first used in a process forked since: see ConditionProtected.
# Their fork handling so costs nothing until used, and they're never registered. A small int: immortal, so free-threaded
# builds don't contend on its refcount
forks = 0
resetting = threading.RLock()  # Held by any thread resetting such an object, so that no two reset one
forked_by: tuple[int, ...] = ()  # The ident of the thread that forked each of those processes: the last, this one


class _ForkAware(Protocol):
    def _after_fork_in_child(self) -> Callable[[], Any] | None:
        raise NotImplementedError


@final
class ForkSafeInstanceTracker(set):
    """
    A set that tracks weak references to objects that have an _after_fork_in_child method. Owns these concerns:

    - Registering objects for atfork handling (and nooping registration on platforms without fork).
    - Unregistering objects from atfork handling (e.g. completed futures). Objects can unregister themselves using the
      callback of the thing returned from register_fork_safety, e.g. "x = register_fork_safety(...); x.__callback__(x).
    - Installing the single atfork handler used by all objects tracked with this system.
    - Minimizing overhead and maximizing performance, especially when thread contention/GC contention is high.
    """

    __slots__ = ()

    instances: ClassVar[list[ForkSafeInstanceTracker]] = []  # All 8: see the end of this module

    @classmethod
    def sharded_instance(
        cls,
    ) -> tuple[Callable[[ReferenceType[_ForkAware]], Any], Callable[[ReferenceType[_ForkAware]], Any]]:
        inst = cls()
        cls.instances.append(inst)
        return inst.add, inst.discard

    @staticmethod
    def register_fork_safety(instance: _ForkAware) -> ReferenceType[_ForkAware]:
        """
        Adds an instance to the fork tracker such that its _after_fork_in_child method is called in the child process
        when fork happens. Returns a weak reference to the supplied instance.

        We do something pretty wacky in the implementation, but it really does pay off in benchmarks. Using a WeakSet
        or other weakref-based datastructure has two major sources of overhead that show up pretty prominently when
        a lot of things are registered on a hot path:
        1. The weakref-supplied data structures themselves cost a fair amount of pure-python time. To avoid that, we
           use a bare set of ReferenceTypes, and ensure that it doesn't get bloated with dead references by having hot
           paths manually remove their references at times. Tombstone bloat is still a risk, though, that should be
           addressed in the future. As it is, you'd have to loop some extremely heavyweight things millions of times for
           it to start causing problems, though.
        2. Using a single tracking data structure (weak or not) for all objects in a threaded program with lots of
           activity ends up making the GC/refcount-based locking on the tracking container a major source of
           contention. This is true in GIL and nogil builds. To cope with *that*, we used a fixed, sharded set of
           tracking sets and pick one based on the ID of the registering thread. Globals are used because a container-
           -of-containers would just move the contention there, and thread IDs are used rather than randomization
           because free-threaded Python builds give garbage collection and refcounting affinity to the thread that
           created a given object (and keying by e.g. id or something else fast and random is about the same speed as
           keying by thread identifier, so why not?).

        Note that the choice of 8 shards for thread ID-based instance tracking is *extremely* unlikely to become a
        bottleneck. That low number wasn't chosen on the assumption that "most programs will not have more than 8
        threads". Rather, it was chosen because we believe that most programs that a) have more than 8 threads and b)
        make heavy, contended use of this library are highly likely to have other, *much* more significant sources of
        thread-contention based overhead than our fork-safety-management code. Tl;dr: we're not saying that 8 threads
        is a performance ceiling; we're saying that if you have more than that you are almost certainly bottlenecked
        so much by other cross-thread stuff that the overhead of fork-tracking datastructure contention is a rounding
        error.
        """
        # Thread-native IDs are sequential on all target/mainstream platforms at the time of this writing. get_ident()
        # IDs, on the other hand, are struct-aligned addresses and thus would not spread out very well.
        match get_native_id() & 7:
            case 0:
                add, remove = _add0, _remove0
            case 1:
                add, remove = _add1, _remove1
            case 2:
                add, remove = _add2, _remove2
            case 3:
                add, remove = _add3, _remove3
            case 4:
                add, remove = _add4, _remove4
            case 5:
                add, remove = _add5, _remove5
            case 6:
                add, remove = _add6, _remove6
            case _:
                add, remove = _add7, _remove7
        registration = ReferenceType(instance, remove)
        add(registration)
        return registration

    if not hasattr(os, "register_at_fork"):

        @staticmethod
        def register_fork_safety(_):
            return _util.UNLOCKED

    @classmethod
    def _after_fork_in_child(cls):
        global forks, resetting, forked_by
        forks += 1
        resetting = threading.RLock()  # A thread that isn't here may have held it
        forked_by = (*forked_by, threading.get_ident())
        # Reset each future's internal state in one pass, then run any callbacks in another pass. Otherwise, callbacks
        # on one AwaitableFuture that mutate another AwaitableFuture's state might hang/deadlock due to misaligned
        # threading.Conditions after fork.
        then = []
        for tracker in cls.instances:
            # TODO can we loop repeatedly in case GC freeing makes changes? And to save a potentially large memory-
            #   dirtying source after fork?
            for registration in list(tracker):
                instance = registration()
                after = None if instance is None else instance._after_fork_in_child()
                if after:  # Tracked still, for processes forked from this one
                    then.append(after)
                else:  # Done with, or freed by a thread that isn't here, which was yet to let go of it
                    tracker.discard(registration)
        while len(then) > 0:  # Popped, so that each is let go of as it runs
            then.pop()()


# Each tracker's add() and discard(), bound once: each access to a method binds it anew, and each reference would keep
# its own discard(). Picked between by register_fork_safety()
_add0, _remove0 = ForkSafeInstanceTracker.sharded_instance()
_add1, _remove1 = ForkSafeInstanceTracker.sharded_instance()
_add2, _remove2 = ForkSafeInstanceTracker.sharded_instance()
_add3, _remove3 = ForkSafeInstanceTracker.sharded_instance()
_add4, _remove4 = ForkSafeInstanceTracker.sharded_instance()
_add5, _remove5 = ForkSafeInstanceTracker.sharded_instance()
_add6, _remove6 = ForkSafeInstanceTracker.sharded_instance()
_add7, _remove7 = ForkSafeInstanceTracker.sharded_instance()

if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=ForkSafeInstanceTracker._after_fork_in_child)
