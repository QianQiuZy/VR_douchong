"""Time-weighted concurrency for one live session, measured in person-milliseconds."""

import datetime
from dataclasses import dataclass

VALID_MS = 15_000
_MILLISECOND = datetime.timedelta(milliseconds=1)
_EPOCH = datetime.datetime(1970, 1, 1, 8)  # Unix epoch in UTC+08:00


def milliseconds(at: datetime.datetime) -> int:
    # All collector times are naive Shanghai wall times, including SQL bucket boundaries.
    return (at - _EPOCH) // _MILLISECOND


@dataclass(slots=True)
class ConcurrencyIntegral:
    due_ms: int
    area: int = 0
    covered_ms: int = 0
    samples: int = 0
    maximum: int = 0
    value: int | None = None
    observed_ms: int = 0
    settled_ms: int = 0
    generation: int = 0

    def pending_ms(self, at: int) -> int:
        if self.value is None:
            return 0
        return max(0, min(at, self.observed_ms + VALID_MS) - self.settled_ms)

    def settle(self, at: int) -> tuple[int, int]:
        elapsed = self.pending_ms(at)
        area = (self.value or 0) * elapsed
        self.settled_ms = max(self.settled_ms, at)
        self.area += area
        self.covered_ms += elapsed
        return area, elapsed

    def observe(self, at: int, value: int, *, websocket: bool) -> None:
        self.value = value
        self.observed_ms = self.settled_ms = at
        self.samples += 1
        self.maximum = max(self.maximum, value)
        if websocket:
            self.due_ms = at + VALID_MS
            self.generation += 1

    def snapshot(self, at: int) -> tuple[float | None, int | None, int | None]:
        tail = self.pending_ms(at)
        covered = self.covered_ms + tail
        area = self.area + (self.value or 0) * tail
        current = self.value if self.observed_ms <= at < self.observed_ms + VALID_MS else None
        return area / covered if covered else None, self.maximum if self.samples else None, current
