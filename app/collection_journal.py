"""Shared SQLite schema and recovery for a collector stopped with its main WAL locked."""

import logging
import sqlite3
from contextlib import closing
from pathlib import Path
from uuid import uuid4

from . import config, runtime_state

logger = logging.getLogger(__name__)
PAYMENT_INSERT = "INSERT INTO payment_work(id,event) VALUES (?,?) ON CONFLICT(id) DO NOTHING"
BATCH_INSERT = "INSERT INTO batch(room,token,data) VALUES(?,?,?)"


def journal_path() -> Path:
    return Path(runtime_state.ROOMS_JSON_PATH).with_suffix(".danmaku.sqlite3")


def handoff_path() -> Path:
    return journal_path().with_suffix(".shutdown.sqlite3")


def connect_journal(path: Path, *, timeout: float = 5) -> sqlite3.Connection:
    connection = sqlite3.connect(path, timeout=timeout)
    try:
        if connection.execute("PRAGMA journal_mode").fetchone()[0] != "wal":
            connection.execute("PRAGMA journal_mode=WAL")
        return connection
    except sqlite3.Error:
        connection.close()
        raise


def prepare_payments(db) -> None:
    db.execute("CREATE TABLE IF NOT EXISTS payment_work ("
               "seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, event TEXT NOT NULL)")


def prepare_danmaku(db) -> None:
    db.execute("CREATE TABLE IF NOT EXISTS journal (id TEXT NOT NULL)")
    db.execute("INSERT INTO journal SELECT ? WHERE NOT EXISTS (SELECT 1 FROM journal)", (uuid4().hex,))
    db.execute("CREATE TABLE IF NOT EXISTS batch (seq INTEGER PRIMARY KEY, room INTEGER NOT NULL, "
               "token TEXT NOT NULL, data TEXT NOT NULL)")
    db.execute("CREATE INDEX IF NOT EXISTS batch_room_seq ON batch(room, seq)")


def save_handoff(kind, rows) -> None:
    """Keep outstanding work ordered even when the primary SQLite file has another writer."""
    path = handoff_path()
    path.touch(mode=0o600, exist_ok=True)
    with closing(connect_journal(path, timeout=config.JOURNAL_SHUTDOWN_TIMEOUT_SECONDS)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("CREATE TABLE IF NOT EXISTS source (id TEXT NOT NULL)")
        db.execute("INSERT INTO source SELECT ? WHERE NOT EXISTS (SELECT 1 FROM source)", (uuid4().hex,))
        db.execute("CREATE TABLE IF NOT EXISTS handoff (seq INTEGER PRIMARY KEY AUTOINCREMENT, "
                   "kind TEXT NOT NULL, room, token TEXT NOT NULL, body TEXT NOT NULL)")
        db.executemany("INSERT INTO handoff(kind,room,token,body) VALUES (?,?,?,?)",
                       ((kind, room, token, body) for room, token, body in rows))


def restore_handoff() -> None:
    """Append to the normal FIFO before admitting new work. A crash after the copy is safe to retry."""
    primary = journal_path()
    path = handoff_path()
    if not path.exists():
        return
    with closing(connect_journal(path)) as source, source:
        source.execute("BEGIN IMMEDIATE")
        if not source.execute("SELECT 1 FROM sqlite_master WHERE name='handoff'").fetchone():
            return
        last, = source.execute("SELECT MAX(seq) FROM handoff").fetchone()
        if last is None:
            return
        identity, = source.execute("SELECT id FROM source").fetchone()
        primary.touch(mode=0o600, exist_ok=True)
        with closing(connect_journal(primary)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("CREATE TABLE IF NOT EXISTS shutdown_import (id TEXT PRIMARY KEY, seq INTEGER NOT NULL)")
            cursor = db.execute("SELECT seq FROM shutdown_import WHERE id=?", (identity,)).fetchone()
            prepare_payments(db)
            prepare_danmaku(db)
            for kind, room, token, body in source.execute(
                "SELECT kind,room,token,body FROM handoff WHERE seq>? ORDER BY seq", (cursor[0] if cursor else 0,)
            ):
                if kind == "payment":
                    db.execute(PAYMENT_INSERT, (token, body))
                elif kind == "danmaku":
                    db.execute(BATCH_INSERT, (room, token, body))
                else:
                    raise ValueError(f"Unknown shutdown work kind: {kind}")
            db.execute("INSERT OR REPLACE INTO shutdown_import(id,seq) VALUES (?,?)", (identity, last))
        source.execute("DELETE FROM handoff WHERE seq<=?", (last,))
    logger.info("[Recovery] 停机待写记录已按序转入主日志")
