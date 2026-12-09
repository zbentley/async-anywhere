from __future__ import annotations

import asyncio
from typing import Any, Callable

from attrs import define, field, validators

from async_anywhere._util import to_seconds


@define(kw_only=True)
class Timer:
    # The countdown each restart() begins, given in seconds or as a timedelta: None, given as float("inf"), for none
    seconds: float | None = field()
    _callback: Callable[[], Any] = field(validator=validators.is_callable())
    _loop: asyncio.AbstractEventLoop | None = field(default=None)
    _handle: asyncio.TimerHandle | None = field(default=None)

    def __attrs_post_init__(self):
        self.seconds = to_seconds(self.seconds, "idle_timeout", require_positive=True)

    def restart(self):
        if self._handle is not None:
            self._handle.cancel()
        if self.seconds is None:
            self._handle = None
        else:
            if (loop := self._loop) is None:
                loop = self._loop = asyncio.get_running_loop()
            self._handle = loop.call_later(self.seconds, self._callback)

    def suspend(self):
        try:
            self._handle.cancel()
        except AttributeError:
            pass
        finally:
            self._handle = None
