"""A single budgeted MySQL read connection; never uses the collector's QueuePool."""

from __future__ import annotations

import datetime
import re
import threading
from contextlib import contextmanager
from dataclasses import dataclass, field

import pymysql
from pymysql.constants import COMMAND

from . import config
from .api_cache_store import CacheStore
from .repositories.super_chat import sc_history_select
from .repositories.tables import month_range, month_str, normalize_month_code, sc_log_table_name
from .runtime_state import SHANGHAI

BASE_TABLES = ("room_info", "room_stats_monthly", "room_blind_box_monthly")
MONTHLY_TABLES = BASE_TABLES[1:]
MONTH_TABLES = (
    "room_live_stats",
    "attention",
    "live_session",
    "live_session_15m_stats",
    "super_chat_log",
    "room_entry_log",
)
TABLE_PATTERN = re.compile(
    r"(?:room_live_stats|attention|live_session|live_session_15m_stats|super_chat_log|room_entry_log)(?:_[0-9]{6})?\Z"
)


class BudgetConnection(pymysql.connections.Connection):
    """Account actual COM_QUERY packets, including connect settings and transactions."""

    def __init__(self, store: CacheStore, stop: threading.Event):
        self.cache_store = store
        self.cache_stop = stop
        super().__init__(
            host=config.DB_CONFIG["host"],
            port=config.DB_CONFIG["port"],
            user=config.DB_CONFIG["user"],
            password=config.DB_CONFIG["password"],
            database=config.DB_CONFIG["db"],
            charset="utf8mb4",
            autocommit=True,
            cursorclass=pymysql.cursors.DictCursor,
            connect_timeout=3,
            read_timeout=5,
            write_timeout=5,
        )

    def _execute_command(self, command, sql):
        if command == COMMAND.COM_QUERY:
            self.cache_store.take_sql(self.cache_stop)
        return super()._execute_command(command, sql)


@dataclass
class Snapshot:
    month: str
    stamp: float
    base: dict[str, list[dict]]
    tables: dict[str, list[dict]]
    months: set[str] = field(default_factory=set)
    recent_entries: list[dict] = field(default_factory=list)
    changed_months: set[str] = field(default_factory=set)


class SnapshotReader:
    def __init__(
        self, store: CacheStore, stop: threading.Event, connect=BudgetConnection
    ):
        self.store = store
        self.stop = stop
        self.connect = connect
        self.connection = None
        self.metadata: set[str] = set()
        self.base: dict[str, list[dict]] = {}
        self.sc: dict[int, dict] = {}
        self.sc_revisions: dict[int, tuple[int, int, int]] = {}
        self.buckets: dict[int, list[dict]] = {}
        self.current_month: str | None = None
        self.hot_months: set[str] = set()
        self.monthly_revisions: dict[str, tuple] = {}

    def query(self, sql: str, params=None) -> list[dict]:
        with self.connection.cursor() as cursor:
            cursor.execute(sql, params)
            return list(cursor.fetchall())

    @contextmanager
    def transaction(self):
        if self.connection is None:
            self.connection = self.connect(self.store, self.stop)
            self.query("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        try:
            self.query("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
            yield
            self.connection.commit()
        except BaseException:
            # Closing a failed transaction rolls it back without an unbudgeted SQL packet.
            self.close()
            raise

    def close(self) -> None:
        if self.connection is not None:
            self.connection.close()
            self.connection = None

    def discover(self) -> None:
        rows = self.query(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s",
            (config.DB_CONFIG["db"],),
        )
        self.metadata = {row["TABLE_NAME"] for row in rows}
        # Old, unarchived hot rows may be the only evidence that a month exists.
        rows = self.query(
            "SELECT month AS month FROM room_stats_monthly UNION "
            "SELECT month FROM room_blind_box_monthly UNION "
            "SELECT month FROM live_session UNION "
            "SELECT month FROM live_session_15m_stats UNION "
            "SELECT DATE_FORMAT(date, '%Y%m') FROM room_live_stats UNION "
            "SELECT DATE_FORMAT(date, '%Y%m') FROM attention UNION "
            "SELECT DATE_FORMAT(send_time, '%Y%m') FROM super_chat_log UNION "
            "SELECT DATE_FORMAT(event_time, '%Y%m') FROM room_entry_log"
        )
        self.hot_months = {
            row["month"] for row in rows if normalize_month_code(row["month"])
        }

    def _monthly_base(self, month):
        return {table: self.query(f"SELECT * FROM `{table}` WHERE month=%s", (month,))
                for table in MONTHLY_TABLES}

    def _historical_revisions(self, month):
        # Metadata cannot detect a manual UPDATE of an existing month. Scan
        # fingerprints periodically, sending only one row per month/table.
        fields = (
            "room_id,gift,guard,super_chat,payer_count,danmaku_count,emoticon_danmaku_count,"
            "captain_danmaku_count,admiral_danmaku_count,governor_danmaku_count,normal_danmaku_count,"
            "danmaku_user_count,danmaku_status,danmaku_top1_ratio,danmaku_top5_ratio,danmaku_top10_ratio,"
            "danmaku_top1pct_ratio,whale_status,whale_top1_ratio,whale_top5_ratio,whale_top10_ratio,"
            "whale_top1pct_ratio,whale_total_revenue",
            "room_id,blind_box_count,blind_box_profit",
        )
        statements = [
            f"SELECT {index} AS kind,month,COUNT(*) AS size,"
            f"BIT_XOR(CAST(CONV(SUBSTRING(SHA2(JSON_ARRAY({columns}),256),1,16),16,10) AS UNSIGNED)) AS revision "
            f"FROM `{table}` WHERE month < %s GROUP BY month"
            for index, (table, columns) in enumerate(zip(MONTHLY_TABLES, fields, strict=True))
        ]
        rows = self.query(" UNION ALL ".join(statements), (month, month))
        revs = {}
        for row in rows:
            revs.setdefault(row["month"], []).append((row["kind"], row["size"], row["revision"]))
        new = {month: tuple(sorted(values)) for month, values in revs.items()}
        return new

    def read_table(self, prefix: str, month: str) -> list[dict]:
        if prefix == "room_entry_log":
            start, end = month_range(month)
            return self.read_entries(start, end)
        if prefix in {"live_session", "live_session_15m_stats"}:
            return self.read_sessions(prefix, month)
        historical = month != month_str()
        if prefix == "super_chat_log" and historical:
            if normalize_month_code(month) != month:
                raise ValueError("invalid SC month")
            if self.has_archive(sc_log_table_name(month)):
                start, end = month_range(month)
                return self.query(
                    sc_history_select(month, "send_time >= %s AND send_time < %s"),
                    (start, end, start, end),
                )
        table = (
            f"{prefix}_{month}"
            if historical and f"{prefix}_{month}" in self.metadata
            else prefix
        )
        if not TABLE_PATTERN.fullmatch(table):
            raise ValueError("invalid cache table")
        start, end = month_range(month)
        name = "send_time" if prefix == "super_chat_log" else "date"
        return self.query(
            f"SELECT * FROM `{table}` WHERE `{name}` >= %s AND `{name}` < %s",
            (start, end),
        )

    def has_archive(self, archive: str) -> bool:
        found = self.query(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s "
            "AND TABLE_NAME=%s",
            (config.DB_CONFIG["db"], archive),
        )
        if not any(row["TABLE_NAME"] == archive for row in found):
            self.metadata.discard(archive)
            return False
        self.metadata.add(archive)
        return True

    def read_sessions(self, prefix: str, month: str) -> list[dict]:
        """Include unarchived cross-month sessions and late bucket writes."""
        keys = {
            "live_session": ("id",),
            "live_session_15m_stats": ("session_id", "bucket_index"),
        }
        if prefix not in keys or normalize_month_code(month) != month:
            raise ValueError("invalid cache session table")
        hot = self.query(f"SELECT * FROM `{prefix}` WHERE month=%s", (month,))
        if month == month_str():
            return hot
        archive = f"{prefix}_{month}"
        # Read hot rows before discovering archives. If a copy/delete commits
        # concurrently, this transaction retains its pre-copy rows in the hot
        # snapshot. Fresh metadata also covers archives absent from discovery.
        if not self.has_archive(archive):
            return hot
        archived = self.query(f"SELECT * FROM `{archive}` WHERE month=%s", (month,))
        # Separate SELECTs tolerate different column sets in older archives.
        # A hot replay/correction takes precedence over its archived copy.
        merged = {tuple(row[key] for key in keys[prefix]): row for row in archived}
        for row in hot:
            identity = tuple(row[key] for key in keys[prefix])
            merged[identity] = {**merged.get(identity, {}), **row}
        return list(merged.values())

    def read_entries(self, start, end) -> list[dict]:
        """Merge hot and archived rows in the same read snapshot, including late writes."""
        if not isinstance(start, datetime.datetime):
            start = datetime.datetime.combine(start, datetime.time.min)
        if not isinstance(end, datetime.datetime):
            end = datetime.datetime.combine(end, datetime.time.min)
        candidates = []
        cursor = start
        while cursor < end:
            candidates.append(f"room_entry_log_{cursor:%Y%m}")
            _, next_month = month_range(cursor.strftime("%Y%m"))
            cursor = datetime.datetime.combine(next_month, datetime.time.min)
        placeholders = ",".join(["%s"] * len(candidates))
        # Discover after the transaction's first data read: archive copy/delete commits
        # then appear either in the hot snapshot or in the discovered archive table.
        found = self.query(
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s "
            f"AND TABLE_NAME IN ({placeholders})",
            (config.DB_CONFIG["db"], *candidates),
        )
        archives = {row["TABLE_NAME"] for row in found} & set(candidates)
        self.metadata.update(archives)
        tables = ["room_entry_log", *sorted(archives)]
        sql = " UNION ".join(
            f"SELECT room_id, uid, event_time FROM `{table}` WHERE event_time >= %s AND event_time < %s"
            for table in tables
        )
        return self.query(sql, tuple(value for _ in tables for value in (start, end)))

    def known_months(self) -> set[str]:
        months = {month_str()} | self.hot_months
        for table in self.metadata:
            if TABLE_PATTERN.fullmatch(table):
                value = normalize_month_code(table.rsplit("_", 1)[-1])
                if value:
                    months.add(value)
        for rows in self.base.values():
            months.update(
                row["month"] for row in rows if normalize_month_code(row.get("month"))
            )
        return months

    def current(self, *, discover: bool = False) -> Snapshot:
        month = month_str()
        stamp = self.store.clock()
        new_revisions = self.monthly_revisions
        # Do not mutate incremental state until the complete read transaction commits.
        with self.transaction():
            if discover or not self.metadata:
                self.discover()
                new_revisions = self._historical_revisions(month)
            base = {"room_info": self.query("SELECT * FROM room_info"), **self._monthly_base(month)}
            tables = {
                table: self.read_table(table, month) for table in MONTH_TABLES[:3]
            }
            # Late danmaku retries can change closed buckets without changing the
            # parent row. Read buckets in one batch rather than silently freezing
            # their values; unchanged response bodies are reused by PayloadBuilder.
            buckets = self.read_table("live_session_15m_stats", month)

            # Counts catch late commits/deletions; fingerprints catch in-place corrections.
            # Only changed rooms' SC lists are re-read, not the whole monthly SC payload.
            start, end = month_range(month)
            counts = self.query(
                "SELECT room_id, COUNT(*) AS count, MAX(id) AS last_id, "
                "BIT_XOR(CAST(CONV(SUBSTRING(SHA2(JSON_ARRAY("
                "id, send_time, uname, uid, price, message), 256), 1, 16), "
                "16, 10) AS UNSIGNED)) AS revision "
                "FROM super_chat_log WHERE send_time >= %s AND send_time < %s GROUP BY room_id",
                (start, end),
            )
            old_sc = self.sc if self.current_month == month else {}
            old_counts = self.sc_revisions if self.current_month == month else {}
            new_counts = {
                int(row["room_id"]): (
                    int(row["count"]),
                    int(row["last_id"]),
                    int(row["revision"]),
                )
                for row in counts
            }
            changed_rooms = {
                rid
                for rid in old_counts.keys() | new_counts.keys()
                if old_counts.get(rid) != new_counts.get(rid)
            }
            if self.current_month != month or discover:
                sc_rows = self.read_table("super_chat_log", month)
            elif changed_rooms:
                placeholders = ",".join(["%s"] * len(changed_rooms))
                sc_rows = self.query(
                    "SELECT * FROM super_chat_log WHERE send_time >= %s AND send_time < %s "
                    f"AND room_id IN ({placeholders})",
                    (start, end, *sorted(changed_rooms)),
                )
            else:
                sc_rows = []
            snapshot_time = datetime.datetime.fromtimestamp(stamp, SHANGHAI).replace(tzinfo=None)
            recent_start = snapshot_time - datetime.timedelta(hours=1)
            month_start = datetime.datetime.combine(start, datetime.time.min)
            entry_rows = self.read_entries(min(month_start, recent_start), end)
            tables["room_entry_log"] = [row for row in entry_rows if row["event_time"] >= month_start]
            recent_entries = [row for row in entry_rows if recent_start <= row["event_time"] < snapshot_time]
        self.base = base
        self.buckets = {}
        for row in buckets:
            self.buckets.setdefault(int(row["session_id"]), []).append(row)
        self.sc = (
            {}
            if discover
            else {
                sid: row
                for sid, row in old_sc.items()
                if int(row["room_id"]) not in changed_rooms
            }
        )
        self.sc.update({int(row["id"]): row for row in sc_rows})
        self.sc_revisions = new_counts
        self.current_month = month
        tables["live_session_15m_stats"] = [
            row for rows in self.buckets.values() for row in rows
        ]
        tables["super_chat_log"] = list(self.sc.values())
        changed = {m for m in new_revisions.keys() | self.monthly_revisions.keys()
                   if new_revisions.get(m) != self.monthly_revisions.get(m)}
        self.monthly_revisions = new_revisions
        return Snapshot(month, stamp, base, tables, self.known_months(), recent_entries, changed)

    def history(self, month: str) -> Snapshot:
        for attempt in range(3):
            stamp = self.store.clock()
            try:
                with self.transaction():
                    tables = {table: self.read_table(table, month) for table in MONTH_TABLES}
                    room_info = self.base.get("room_info")
                    if room_info is None:
                        room_info = self.query("SELECT * FROM room_info")
                    base = {"room_info": room_info, **self._monthly_base(month)}
                return Snapshot(month, stamp, base, tables, self.known_months())
            except pymysql.OperationalError as exc:
                # MySQL 5.7 rejects an archive created after the read view (1412).
                # transaction() closed the failed connection. Retry the WHOLE
                # month in a new snapshot, never combine different read views.
                if not exc.args or exc.args[0] != 1412 or attempt == 2:
                    raise
        raise AssertionError("unreachable history retry state")
