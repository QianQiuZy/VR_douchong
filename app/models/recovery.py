from sqlalchemy import BigInteger, Column, DateTime, Integer, String

from ..data_types import ROOM_ID
from ..database import Base


class DanmakuReplayCursor(Base):
    """Last committed batch for one room, journal and SQL write phase."""

    __tablename__ = "danmaku_replay_cursor"
    stream = Column(String(64), primary_key=True)
    token = Column(String(32), nullable=False)


class PaymentReceipt(Base):
    """Permanent receipt for a normalized payment and its optional session attachment."""

    __tablename__ = "payment_receipt"
    token = Column(String(32), primary_key=True)
    attached = Column(Integer, nullable=False, default=0)
    metrics_pending = Column(Integer, nullable=False, server_default="0")
    attachment_metrics_pending = Column(Integer, nullable=False, server_default="0")


class PaymentIdentity(Base):
    """One trustworthy upstream alias, scoped to the room and payment protocol."""

    __tablename__ = "payment_identity"
    room_id = Column(ROOM_ID, primary_key=True)
    identity = Column(String(64), primary_key=True)
    token = Column(String(32), nullable=False)


class MetricArchiveReceipt(Base):
    """Committed MySQL archive version awaiting the matching Redis expiry."""

    __tablename__ = "metric_archive_receipt"
    scope = Column(String(120), primary_key=True)
    kind = Column(String(12), nullable=False)
    revision = Column(BigInteger, nullable=False)
    archived_at = Column(DateTime, nullable=False)
    pending = Column(Integer, nullable=False, index=True)
