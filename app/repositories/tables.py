"""Shared monthly table naming and archive-table persistence helpers."""

import datetime
import logging
import re
from collections import namedtuple
from collections.abc import Callable
from dataclasses import dataclass, field

from sqlalchemy import inspect, text
from sqlalchemy.exc import SQLAlchemyError

from ..database import engine
from ..runtime_state import SHANGHAI

logger = logging.getLogger(__name__)


BUCKET_FIELDS = (
    "bucket_index", "start_time", "end_time", "gift", "guard", "super_chat",
    "blind_box_count", "blind_box_profit", "danmaku_count", "captain_danmaku_count",
    "admiral_danmaku_count", "governor_danmaku_count", "normal_danmaku_count",
    "avg_concurrency", "max_concurrency", "sample_count", "payer_count", "danmaku_user_count",
    "emoticon_danmaku_count",
)


# The cache reader and the direct report must project exactly the same metric order.
BucketRow = namedtuple("BucketRow", ("session_id", "room_id", *BUCKET_FIELDS))


def archive_projection(fields, available) -> str:
    return ", ".join(f"`{name}`" if name in available else f"NULL AS {name}" for name in fields)


@dataclass
class ReportTableMetadata:
    """Memoize reflection results for one report operation only."""

    table_exists: Callable[[str], bool]
    reflect_columns: Callable[[str], frozenset[str]]
    _existing_tables: dict[str, bool] = field(default_factory=dict)
    _columns_by_table: dict[str, frozenset[str]] = field(default_factory=dict)

    def has_table(self, table_name: str) -> bool:
        if table_name not in self._existing_tables:
            self._existing_tables[table_name] = self.table_exists(table_name)
        return self._existing_tables[table_name]

    def column_names(self, table_name: str) -> frozenset[str]:
        if table_name not in self._columns_by_table:
            self._columns_by_table[table_name] = self.reflect_columns(table_name)
        return self._columns_by_table[table_name]


def month_str(dt: datetime.datetime | None = None) -> str:
    """Return the runtime month code for a datetime or the current instant."""
    dt = dt or datetime.datetime.now(SHANGHAI).replace(tzinfo=None)
    return dt.strftime("%Y%m")


def month_range(month: str) -> tuple[datetime.date, datetime.date]:
    """Return the inclusive month start and exclusive next-month date."""
    year = int(month[:4])
    mon = int(month[4:])
    start = datetime.date(year, mon, 1)
    end = datetime.date(year + 1, 1, 1) if mon == 12 else datetime.date(year, mon + 1, 1)
    return start, end


def normalize_month_code(raw: str | None) -> str | None:
    """Normalize YYYYMM or YYYY-MM month input, returning None when invalid."""
    if not raw:
        return None
    value = raw.strip()
    compact_match = re.fullmatch(r"([0-9]{4})([0-9]{2})", value)
    dashed_match = re.fullmatch(r"([0-9]{4})-([0-9]{2})", value)
    if compact_match:
        year, month = compact_match.group(1), compact_match.group(2)
    elif dashed_match:
        year, month = dashed_match.group(1), dashed_match.group(2)
    else:
        return None
    try:
        year_number = int(year)
        month_number = int(month)
        if 1 <= year_number <= 9998 and 1 <= month_number <= 12:
            return f"{year}{month}"
    except ValueError:
        return None
    return None


def sc_log_table_name(month_code: str) -> str:
    return f"super_chat_log_{month_code}"


def live_session_table_name(month_code: str) -> str:
    return f"live_session_{month_code}"


def room_live_stats_table_name(month_code: str) -> str:
    return f"room_live_stats_{month_code}"


def live_session_15m_stats_table_name(month_code: str) -> str:
    return f"live_session_15m_stats_{month_code}"


def attention_table_name(month_code: str) -> str:
    return f"attention_{month_code}"


def is_current_month(month_code: str) -> bool:
    return month_code == month_str()


def sc_log_table_exists(table_name: str) -> bool:
    try:
        return inspect(engine).has_table(table_name)
    except SQLAlchemyError as exc:
        logger.error(f"[SuperChatLog] 检查表存在失败: {exc}")
        return False


def _ensure_archive_table(month_code: str, table_prefix: str, source_table: str, label: str) -> str:
    table_name = f"{table_prefix}_{month_code}"
    if sc_log_table_exists(table_name):
        return table_name
    try:
        with engine.begin() as conn:
            conn.execute(text(f"CREATE TABLE IF NOT EXISTS `{table_name}` LIKE `{source_table}`"))
        logger.info(f"[{label}] 已确保归档表存在: {table_name}")
    except SQLAlchemyError as exc:
        logger.error(f"[{label}] 创建归档表失败 {table_name}: {exc}")
    return table_name


def ensure_sc_archive_table(month_code: str) -> str:
    return _ensure_archive_table(month_code, "super_chat_log", "super_chat_log", "SuperChatLog")


def ensure_live_session_archive_table(month_code: str) -> str:
    return _ensure_archive_table(month_code, "live_session", "live_session", "LiveSession")


def ensure_room_live_stats_archive_table(month_code: str) -> str:
    return _ensure_archive_table(month_code, "room_live_stats", "room_live_stats", "RoomLiveStats")


def ensure_live_session_15m_stats_archive_table(month_code: str) -> str:
    return _ensure_archive_table(
        month_code,
        "live_session_15m_stats",
        "live_session_15m_stats",
        "LiveSession15mStats",
    )


def ensure_attention_archive_table(month_code: str) -> str:
    return _ensure_archive_table(month_code, "attention", "attention", "Attention")
