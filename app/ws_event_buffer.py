"""A bounded window of unassigned session metrics per connected room."""

import asyncio
import datetime
import logging
from collections import Counter, deque
from dataclasses import dataclass, field
from time import monotonic

from . import DanmakuCounts

WINDOW_SECONDS = 60
ROOM_LIMIT = 2048
FUTURE_TOLERANCE = datetime.timedelta(seconds=2)
logger = logging.getLogger(__name__)


@dataclass(slots=True)
class BucketPayments:
    last_event: datetime.datetime
    amounts: Counter[str] = field(default_factory=Counter)
    uids: set[int] = field(default_factory=set)


class RoomEventBuffer:
    def __init__(self) -> None:
        self.events: deque[tuple[float, datetime.datetime, DanmakuCounts | dict | int, int]] = deque(maxlen=ROOM_LIMIT)
        self.timer: asyncio.TimerHandle | None = None
        self.overflowed = False

    def _prune(self, now: float) -> None:
        while self.events and self.events[0][0] + WINDOW_SECONDS <= now:
            self.events.popleft()

    def _expire(self) -> None:
        now = monotonic()
        self._prune(now)
        self.timer = None
        if self.events:
            delay = self.events[0][0] + WINDOW_SECONDS - now
            self.timer = asyncio.get_running_loop().call_later(delay, self._expire)

    def add(self, room_id: int, event_time: datetime.datetime, metrics: DanmakuCounts | dict | int, uid: int) -> None:
        now = monotonic()
        self._prune(now)
        if len(self.events) == ROOM_LIMIT and not self.overflowed:
            logger.warning("[WS] 等待开播确认的缓存已满，将淘汰最早事件 room_id=%s limit=%s", room_id, ROOM_LIMIT)
            self.overflowed = True
        self.events.append((now, event_time, metrics, uid))
        if self.timer is None:
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return  # Synchronous consumers prune on the next add or drain.
            self.timer = loop.call_later(WINDOW_SECONDS, self._expire)

    def finish(self) -> None:
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
        self._prune(monotonic())
