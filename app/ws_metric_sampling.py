"""Calibrate socket samples against existing HTTP metrics before reusing them."""

import logging
from dataclasses import dataclass
from time import monotonic

from . import runtime_state

logger = logging.getLogger(__name__)
MATCHING_SAMPLES = 5
RESAMPLE_SECONDS = 120
FRESH_SECONDS = {"concurrency": 15, "fans": 30, "status": 30}


@dataclass(slots=True)  # MUTABLE_OK
class Sample:
    value: int
    received: float
    epoch: object
    matches: int = 0
    checked_at: float = float("-inf")
    compared_at: float = float("-inf")


_samples: dict[tuple[int, str], Sample] = {}


def _epoch(room_id):
    client = runtime_state.ROOM_CLIENTS.get(room_id)
    if client is None:
        return None
    snapshot = getattr(client, "health_snapshot", None)
    health = snapshot() if snapshot else {}
    return (id(client), health["connected_at"]) if health.get("authenticated") else None


def pushed(room_id: int, metric: str, value: object) -> None:
    epoch = _epoch(room_id)
    if epoch is None or type(value) is not int or value < 0:
        return
    key = room_id, metric
    stamp = monotonic()
    sample = _samples.get(key)
    if sample and sample.epoch == epoch:
        sample.value = value
        sample.received = stamp
    else:
        _samples[key] = Sample(value, stamp, epoch)


def _sample(room_id, metric, max_age):
    sample = _samples.get((room_id, metric))
    if sample is None or sample.epoch != _epoch(room_id) or monotonic() - sample.received > max_age:
        return None
    return sample


def compare(room_id: int, metric: str, value: int | None) -> None:
    sample = _sample(room_id, metric, 5 if metric != "status" else FRESH_SECONDS["status"])
    if sample is None:
        return
    if value is None:
        sample.matches = 0
        return
    if sample.received <= sample.compared_at:
        return
    previous = sample.matches
    sample.matches = previous + 1 if value == sample.value else 0
    sample.checked_at = monotonic()
    sample.compared_at = sample.received
    if previous < MATCHING_SAMPLES <= sample.matches or previous >= MATCHING_SAMPLES > sample.matches:
        logger.info("[WS校验] room_id=%s metric=%s matches=%s", room_id, metric, sample.matches)


def calibrated(room_id: int, metric: str) -> int | None:
    sample = _sample(room_id, metric, FRESH_SECONDS[metric])
    if sample and sample.matches >= MATCHING_SAMPLES and monotonic() - sample.checked_at < RESAMPLE_SECONDS:
        return sample.value
    return None


def status_priority(room_id: int) -> bool:
    signal = _sample(room_id, "status", FRESH_SECONDS["status"])
    return bool(signal and signal.value != runtime_state.LAST_STATUS.get(room_id))
