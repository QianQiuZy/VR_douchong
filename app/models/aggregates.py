import datetime
from typing import overload

from sqlalchemy import (
    BigInteger,
    Column,
    Date,
    DateTime,
    Index,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    String,
)
from sqlalchemy.orm import Session

from .. import DanmakuCounts
from ..danmaku_metrics import initial_monthly_count
from ..data_types import GIFT_AMOUNT, ROOM_ID, WHOLE_YUAN
from ..database import Base
from ..repositories.live_stats import (
    add_daily_metrics,
    add_duration,
    month_aggregate_for_month,
    month_steel_coin_for_month,
)
from ..repositories.monthly import (
    add_blind_box_amounts,
    add_danmaku_counts,
    add_room_stats_amounts,
    set_room_payer_count,
)
from ..repositories.tables import ReportTableMetadata


class RoomStatsMonthly(Base):
    """按月累计礼物/上舰/SC；主键：room_id + month"""

    __tablename__ = "room_stats_monthly"
    room_id = Column(ROOM_ID, nullable=False)
    month = Column(String(6), nullable=False)
    gift = Column(GIFT_AMOUNT, default=0, nullable=False)
    guard = Column(WHOLE_YUAN, default=0, nullable=False)
    super_chat = Column(WHOLE_YUAN, default=0, nullable=False)
    payer_count = Column(Integer, default=0, nullable=False)
    danmaku_count = Column(Integer, default=0, nullable=True)
    emoticon_danmaku_count = Column(Integer, nullable=True)
    danmaku_user_count = Column(Integer, default=initial_monthly_count, nullable=True)
    danmaku_status = Column(String(16), nullable=True)
    danmaku_top1_ratio = Column(Numeric(12, 8), nullable=True)
    danmaku_top5_ratio = Column(Numeric(12, 8), nullable=True)
    danmaku_top10_ratio = Column(Numeric(12, 8), nullable=True)
    danmaku_top1pct_ratio = Column(Numeric(12, 8), nullable=True)
    captain_danmaku_count = Column(Integer, default=0, nullable=True)
    admiral_danmaku_count = Column(Integer, default=0, nullable=True)
    governor_danmaku_count = Column(Integer, default=0, nullable=True)
    normal_danmaku_count = Column(Integer, default=0, nullable=True)
    whale_top1_amount = Column(BigInteger, default=0, nullable=False)
    whale_top1_ratio = Column(Numeric(12, 8), nullable=True)
    whale_top5_amount = Column(BigInteger, default=0, nullable=False)
    whale_top5_ratio = Column(Numeric(12, 8), nullable=True)
    whale_top10_amount = Column(BigInteger, default=0, nullable=False)
    whale_top10_ratio = Column(Numeric(12, 8), nullable=True)
    whale_top1pct_amount = Column(BigInteger, default=0, nullable=False)
    whale_top1pct_ratio = Column(Numeric(12, 8), nullable=True)
    whale_total_revenue = Column(BigInteger, default=0, nullable=False)
    whale_attributed_revenue = Column(BigInteger, default=0, nullable=False)
    whale_unattributed_revenue = Column(BigInteger, default=0, nullable=False)
    whale_payer_count = Column(Integer, default=0, nullable=False)
    whale_status = Column(String(16), nullable=True)
    whale_metric_version = Column(Integer, default=1, nullable=False)
    whale_calculated_at = Column(DateTime, nullable=True)
    __table_args__ = (
        PrimaryKeyConstraint("room_id", "month", name="pk_room_month"),
        Index("idx_rsm_month", "month"),
    )

    @classmethod
    def add_amounts(
        cls, room_id: int, month: str, gift: float = 0.0, guard: float = 0.0, super_chat: float = 0.0
    ) -> None:
        add_room_stats_amounts(cls, room_id, month, gift, guard, super_chat)

    @classmethod
    def set_payer_count(cls, room_id: int, month: str, count: int) -> None:
        set_room_payer_count(cls, room_id, month, count)

    @classmethod
    def add_danmaku_counts(cls, room_id: int, month: str, counts: DanmakuCounts) -> bool:
        return add_danmaku_counts(cls, room_id, month, counts)


class RoomBlindBoxMonthly(Base):
    """按月累计盲盒数量/盈亏；主键：room_id + month"""

    __tablename__ = "room_blind_box_monthly"
    id = Column(Integer, primary_key=True, autoincrement=True)
    room_id = Column(ROOM_ID, nullable=False)
    month = Column(String(6), nullable=False)
    blind_box_count = Column(Integer, default=0, nullable=False)
    blind_box_profit = Column(Integer, default=0, nullable=False)
    __table_args__ = (
        Index("idx_rbbm_month", "month"),
        Index("idx_rbbm_room_month", "room_id", "month", unique=True),
    )

    @classmethod
    def add_amounts(cls, room_id: int, month: str, count: int = 0, profit: int = 0) -> None:
        add_blind_box_amounts(cls, room_id, month, count, profit)


class RoomLiveStats(Base):
    """按自然日累计直播、流水和去重人数。"""

    __tablename__ = "room_live_stats"
    room_id = Column(ROOM_ID, nullable=False)
    date = Column(Date, nullable=False)
    duration = Column(Integer, default=0, nullable=False)
    invalid_live_seconds = Column(Integer, default=0, server_default="0", nullable=False)
    gift = Column(GIFT_AMOUNT, default=0, nullable=False)
    guard = Column(WHOLE_YUAN, default=0, nullable=False)
    super_chat = Column(WHOLE_YUAN, default=0, nullable=False)
    payer_count = Column(Integer, default=0, nullable=False)
    steel_coin_count = Column(Integer, default=0, nullable=False)
    __table_args__ = (
        PrimaryKeyConstraint("room_id", "date", name="pk_room_date"),
        Index("idx_rls_date", "date"),
    )

    @classmethod
    def add_duration(cls, room_id: int, date_value: datetime.date, seconds: int) -> None:
        add_duration(cls, room_id, date_value, seconds)

    @classmethod
    def add_metrics(
        cls,
        room_id: int,
        date_value: datetime.date,
        gift: float = 0.0,
        guard: float = 0.0,
        super_chat: float = 0.0,
        payer_count: int | None = None,
        steel_coin_delta: int = 0,
    ) -> None:
        add_daily_metrics(cls, room_id, date_value, gift, guard, super_chat, payer_count, steel_coin_delta)

    @overload
    @classmethod
    def month_aggregate_for_month(
        cls,
        room_id: int,
        month: str,
        session: Session | None = None,
        metadata: ReportTableMetadata | None = None,
    ) -> tuple[int, int]: ...

    @overload
    @classmethod
    def month_aggregate_for_month(
        cls,
        room_id: list[int],
        month: str,
        session: Session | None = None,
        metadata: ReportTableMetadata | None = None,
    ) -> dict[int, tuple[int, int]]: ...

    @classmethod
    def month_aggregate_for_month(
        cls,
        room_id: int | list[int],
        month: str,
        session: Session | None = None,
        metadata: ReportTableMetadata | None = None,
    ) -> tuple[int, int] | dict[int, tuple[int, int]]:
        return month_aggregate_for_month(cls, room_id, month, session=session, metadata=metadata)

    @overload
    @classmethod
    def month_steel_coin_for_month(
        cls,
        room_id: int,
        month: str,
        session: Session | None = None,
        metadata: ReportTableMetadata | None = None,
    ) -> int: ...

    @overload
    @classmethod
    def month_steel_coin_for_month(
        cls,
        room_id: list[int],
        month: str,
        session: Session | None = None,
        metadata: ReportTableMetadata | None = None,
    ) -> dict[int, int]: ...

    @classmethod
    def month_steel_coin_for_month(
        cls,
        room_id: int | list[int],
        month: str,
        session: Session | None = None,
        metadata: ReportTableMetadata | None = None,
    ) -> int | dict[int, int]:
        return month_steel_coin_for_month(cls, room_id, month, session=session, metadata=metadata)
