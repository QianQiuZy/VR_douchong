"""A bounded window of unassigned session metrics per connected room."""

import asyncio
import datetime
import logging
from collections import Counter, deque
from dataclasses import dataclass, field
from time import monotonic
from typing import TYPE_CHECKING

from . import DanmakuCounts

if TYPE_CHECKING:
    from .repositories.payments import Payment

type BufferedMetric = DanmakuCounts | dict | int | Payment

WINDOW_SECONDS = 60
ROOM_LIMIT = 2048
FUTURE_TOLERANCE = datetime.timedelta(seconds=2)
logger = logging.getLogger(__name__)


@dataclass(slots=True)
class BucketPayments:
    last_event: datetime.datetime
    amounts: Counter[str] = field(default_factory=Counter)
    uids: set[int] = field(default_factory=set)


@dataclass(eq=False, slots=True)
class BufferSegment:
    live_start: datetime.datetime | None = None
    live_key: str = ""
    released: tuple[int, datetime.datetime, datetime.datetime] | None = None


class RoomEventBuffer:
    def __init__(self) -> None:
        self.opening: BufferSegment | None = BufferSegment()
        self.tail: BufferSegment | None = None
        self.receiving = True
        self.end_at: datetime.datetime | None = None
        self.events: deque[tuple[float, datetime.datetime, BufferedMetric, int, BufferSegment]] = deque(maxlen=ROOM_LIMIT)
        self.timer: asyncio.TimerHandle | None = None
        self.overflowed = False

    @property
    def current(self) -> BufferSegment | None:
        return (self.opening or self.tail) if self.receiving else None

    def corroborates_restart(self, start: datetime.datetime) -> bool:
        return (self.end_at is not None and self.end_at.replace(microsecond=0) <= start
                and self.opening is not None and self.opening.live_start == start)

    def announce_live(self, start: datetime.datetime | None, key: str) -> bool:
        opening = self.opening
        if opening is not None:
            if start and opening.live_start and start < opening.live_start:
                return False
            same_key = not key or not opening.live_key or opening.live_key == key
            same_start = not start or not opening.live_start or opening.live_start == start
            if same_key and same_start:
                duplicate = (self.receiving and (not start or opening.live_start == start)
                             and (not key or opening.live_key == key))
                opening.live_key = opening.live_key or key
                opening.live_start = opening.live_start or start
                self.receiving = True
                return not duplicate
        self.opening = BufferSegment(start, key)
        self.receiving = True
        return True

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

    def add(self, room_id: int, event_time: datetime.datetime, metrics: BufferedMetric,
            uid: int, *, segment: BufferSegment | None = None) -> None:
        segment = segment or self.current
        if segment is None:
            return
        now = monotonic()
        self._prune(now)
        if len(self.events) == ROOM_LIMIT and not self.overflowed:
            logger.warning("[WS] 等待开播确认的缓存已满，将淘汰最早事件 room_id=%s limit=%s", room_id, ROOM_LIMIT)
            self.overflowed = True
        self.events.append((now, event_time, metrics, uid, segment))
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
