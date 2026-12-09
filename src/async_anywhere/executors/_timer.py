from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any, Callable

from attrs import define, field, validators


@define(kw_only=True)
class Timer:
    # The countdown each restart() begins, given in seconds or as a timedelta: None, given as float("inf"), for none
    seconds: float | None = field()
    _callback: Callable[[], Any] = field(validator=validators.is_callable())
    _loop: asyncio.AbstractEventLoop = field(init=False)  # That of its first countdown: unset till then
    _handle: asyncio.TimerHandle | None = field(default=None)

    def __attrs_post_init__(self):
        if isinstance(self.seconds, timedelta):
            self.seconds = self.seconds.total_seconds()
        if not isinstance(self.seconds, (int, float)):
            raise TypeError(f"idle_timeout must be a number of seconds or a timedelta, not {self.seconds!r}")
        if not self.seconds > 0:  # NaN too
            raise ValueError(f"idle_timeout must be positive, not {self.seconds!r}")
        if self.seconds == float("inf"):
            self.seconds = None

    def restart(self):
        if self._handle is not None:
            self._handle.cancel()
        if self.seconds is None:
            self._handle = None
        else:
            try:
                loop = self._loop
            except AttributeError:  # Its first countdown: on the loop it counts down on from then on (see _job())
                loop = self._loop = asyncio.get_running_loop()
            self._handle = loop.call_later(self.seconds, self._callback)

    def suspend(self):
        if self._handle is not None:
            self._handle.cancel()
            self._handle = None
