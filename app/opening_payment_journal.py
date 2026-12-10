"""Persist confirmed opening payments in the room configuration's recovery journal."""

import json
import sqlite3
from collections import Counter, deque
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from . import DanmakuBucketTarget
from .collection_journal import PRIMARY_BUSY_TIMEOUT, journal_path, write_journal
from .ws_event_buffer import BucketPayments


@dataclass(slots=True)  # MUTABLE_OK
class OpeningPayments:
    session_id: int
    token: str
    groups: dict[DanmakuBucketTarget, BucketPayments]
    stored: bool = False


def store(room_id: int, queue: deque[OpeningPayments]) -> None:
    pending = [batch for batch in queue if not batch.stored]
    if not pending:
        return
    room_key = room_id if room_id < 2**63 else f"u{room_id}"
    rows = []
    for batch in pending:
        groups = [
            {
                "month": target.month,
                "bucket_index": target.bucket_index,
                "start_time": target.start_time.isoformat(),
                "end_time": target.end_time.isoformat(),
                "last_event": group.last_event.isoformat(),
                "amounts": group.amounts,
                "uids": sorted(group.uids),
            }
            for target, group in batch.groups.items()
        ]
        rows.append((room_key, batch.session_id, batch.token, json.dumps(groups, default=str)))
    with write_journal() as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='opening_payment'").fetchone():
            db.execute("CREATE TABLE opening_payment (seq INTEGER PRIMARY KEY, room INTEGER NOT NULL, "
                       "session_id INTEGER NOT NULL, token TEXT NOT NULL UNIQUE, groups_json TEXT NOT NULL)")
        db.executemany("INSERT INTO opening_payment(room,session_id,token,groups_json) VALUES(?,?,?,?) "
                       "ON CONFLICT(token) DO NOTHING", rows)
    for batch in pending:
        batch.stored = True


def load() -> dict[int, deque[OpeningPayments]]:
    rooms: dict[int, deque[OpeningPayments]] = {}
    path = journal_path()
    if not path.exists():
        return rooms
    with closing(sqlite3.connect(path, timeout=PRIMARY_BUSY_TIMEOUT)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='opening_payment'").fetchone():
            return rooms
        for room_id, session_id, token, data in db.execute(
            "SELECT room,session_id,token,groups_json FROM opening_payment ORDER BY seq"
        ):
            room_id = int(str(room_id).removeprefix("u"))
            groups = {}
            for group in json.loads(data):
                target = DanmakuBucketTarget(
                    session_id, room_id, group["month"], group["bucket_index"],
                    datetime.fromisoformat(group["start_time"]), datetime.fromisoformat(group["end_time"]),
                )
                groups[target] = BucketPayments(
                    datetime.fromisoformat(group["last_event"]), Counter({name: Decimal(str(value)) if name in ("gift", "guard", "super_chat")
                             else int(value) for name, value in group["amounts"].items()}), set(group["uids"]),
                )
            rooms.setdefault(room_id, deque()).append(OpeningPayments(session_id, token, groups, stored=True))
    return rooms


def acknowledge(token: str) -> None:
    with write_journal() as db:
        db.execute("DELETE FROM opening_payment WHERE token=?", (token,))
