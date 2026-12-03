"""Persist confirmed opening payments in the room configuration's recovery journal."""

import json
import sqlite3
from collections import Counter, deque
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime

from . import DanmakuBucketTarget
from .danmaku_recovery import journal_path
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
    path = journal_path()
    if not path.exists():
        path.touch(mode=0o600, exist_ok=True)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS opening_payment (seq INTEGER PRIMARY KEY, room INTEGER NOT NULL, "
                   "session_id INTEGER NOT NULL, token TEXT NOT NULL UNIQUE, groups_json TEXT NOT NULL)")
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
            db.execute("INSERT INTO opening_payment(room,session_id,token,groups_json) VALUES(?,?,?,?) "
                       "ON CONFLICT(token) DO NOTHING", (room_id, batch.session_id, batch.token, json.dumps(groups)))
    for batch in pending:
        batch.stored = True


def load() -> dict[int, deque[OpeningPayments]]:
    rooms: dict[int, deque[OpeningPayments]] = {}
    path = journal_path()
    if not path.exists():
        return rooms
    with closing(sqlite3.connect(path)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='opening_payment'").fetchone():
            return rooms
        for room_id, session_id, token, data in db.execute(
            "SELECT room,session_id,token,groups_json FROM opening_payment ORDER BY seq"
        ):
            groups = {}
            for group in json.loads(data):
                target = DanmakuBucketTarget(
                    session_id, room_id, group["month"], group["bucket_index"],
                    datetime.fromisoformat(group["start_time"]), datetime.fromisoformat(group["end_time"]),
                )
                groups[target] = BucketPayments(
                    datetime.fromisoformat(group["last_event"]), Counter(group["amounts"]), set(group["uids"]),
                )
            rooms.setdefault(room_id, deque()).append(OpeningPayments(session_id, token, groups, stored=True))
    return rooms


def acknowledge(token: str) -> None:
    with closing(sqlite3.connect(journal_path())) as db, db:
        db.execute("DELETE FROM opening_payment WHERE token=?", (token,))
