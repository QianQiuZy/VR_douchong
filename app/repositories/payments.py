"""Commit payment amounts before projecting their idempotent Redis metrics."""

import datetime
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
from uuid import uuid4

from sqlalchemy import case, func, select, text
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.exc import SQLAlchemyError

from .. import DanmakuBucketTarget, danmaku_metrics
from ..data_types import money
from ..database import Session
from ..models import (
    LiveSession, LiveSession15mStats, PaymentIdentity, PaymentReceipt, RoomBlindBoxMonthly,
    RoomLiveStats, RoomStatsMonthly, SuperChatLog,
)
from ..redis_metrics import register_payer
from ..whale_metrics import RevenueType, record_whale_revenue
from .history import notify_history_change
from .live_sessions import add_payment_values
from .live_stats import move_daily_stats
from .metric_archive import remember, remember_days, remember_legacy_steel, remember_month_payers
from .session_15m import _find_archived_bucket, has_bucket_metrics
from .tables import (
    ensure_live_session_15m_stats_archive_table, ensure_room_live_stats_archive_table,
    ensure_sc_archive_table, is_current_month, live_session_table_name, month_range, sc_log_table_exists,
)


@dataclass(frozen=True, slots=True)
class Payment:
    room_id: int
    event_time: datetime.datetime
    uid: int
    category: RevenueType
    coins: int
    identities: tuple[str, ...]
    token: str
    target: DanmakuBucketTarget | None = None
    blind_count: int = 0
    blind_profit: int = 0
    steel: bool = False
    sc_log: tuple[str, str] | None = None
    whale_shares: tuple[tuple[int, int], ...] = ()

    @classmethod
    def create(cls, room_id, at, uid, category, coins, identities, **values):
        return cls(room_id, at, uid, category, coins, tuple(identities), uuid4().hex, **values)


def _claim(db, event: Payment) -> bool:
    """Register every alias so either wire representation resolves to the same receipt."""
    aliases = tuple(sorted({sha256(identity.encode()).hexdigest() for identity in event.identities}))
    if not aliases:
        return True
    model = PaymentIdentity
    stmt = insert(model).values([
        {"room_id": event.room_id, "identity": identity, "token": event.token} for identity in aliases
    ])
    db.execute(stmt.on_duplicate_key_update(token=model.token))
    tokens = set(db.scalars(select(model.token).where(
        model.room_id == event.room_id, model.identity.in_(aliases)
    ).with_for_update()))
    if tokens != {event.token}:
        # The alternate representation may carry a previously unseen alias.
        # Record it under the original receipt when there is a single match.
        previous = tokens - {event.token}
        if len(previous) != 1:
            db.query(model).filter(model.room_id == event.room_id, model.identity.in_(aliases),
                                   model.token == event.token).delete()
            return False
        db.query(model).filter(model.room_id == event.room_id, model.identity.in_(aliases),
                               model.token == event.token).update({"token": previous.pop()})
        return False
    return True


def _upsert(db, model, keys, amounts, maxima=None, **seed):
    maxima = maxima or {}
    additions = {name: getattr(model, name) + delta for name, delta in amounts.items()}
    updates = {name: func.greatest(getattr(model, name), value) for name, value in maxima.items()}
    if not additions and not updates:
        return
    db.execute(insert(model).values(**keys, **seed, **amounts, **maxima)
               .on_duplicate_key_update(**additions, **updates))


def _add_daily(db, event, day_table, value, payer_count, steel_count):
    keys = {"room_id": event.room_id, "date": event.event_time.date()}
    amounts = {event.category: value}
    if day_table == RoomLiveStats.__tablename__:
        _upsert(db, RoomLiveStats, keys, amounts,
                {name: count for name, count in (("payer_count", payer_count), ("steel_coin_count", steel_count))
                 if count is not None})
        return
    day = keys["date"]
    move_daily_stats(db, day_table, day, day + datetime.timedelta(days=1), room_id=event.room_id)
    field = event.category
    db.execute(text(
        f"INSERT INTO `{day_table}` (room_id, date, duration, gift, guard, super_chat, payer_count, steel_coin_count) "
        "VALUES (:room_id, :date, 0, :gift, :guard, :super_chat, :payers, :steel) "
        f"ON DUPLICATE KEY UPDATE {field} = {field} + :{field}, "
        "payer_count = GREATEST(payer_count, :payers), steel_coin_count = GREATEST(steel_coin_count, :steel)"
    ), {**keys, **{"gift": 0, "guard": 0, "super_chat": 0}, field: value,
        "payers": payer_count or 0, "steel": steel_count or 0})



def _attach(db, event, amounts, session_size, bucket_size):
    target = event.target
    key = {"sid": target.session_id, "month": target.month}
    parent = db.execute(text(
        "SELECT id FROM live_session WHERE id=:sid AND month=:month FOR UPDATE"
    ), key).scalar()
    archive = None
    if parent is not None:
        add_payment_values(db, LiveSession, target.session_id, amounts, session_size)
    else:
        archive = live_session_table_name(target.month)
        if not sc_log_table_exists(archive):
            raise SQLAlchemyError("Missing parent for payment")
        assignments = ", ".join([
            *(f"{name}={name}+:{name}" for name in amounts),
            "payer_count=GREATEST(payer_count,:payers)",
        ])
        result = db.execute(text(
            f"UPDATE `{archive}` SET {assignments} WHERE id=:sid"
        ), {**key, **amounts, "payers": session_size or 0})
        if not result.rowcount:
            raise SQLAlchemyError("Missing archived parent for payment")

    if archive and session_size:
        remember(db, "payer", {f"vr:payer:session:{target.session_id}": session_size})

    bucket_keys = dict(session_id=target.session_id, bucket_index=target.bucket_index)
    archived = _find_archived_bucket(db, target.month, target.session_id, target.bucket_index)
    end = min(target.end_time, max(target.start_time, event.event_time))
    if archived:
        bucket_table, available = archived
        updates = {name: delta for name, delta in amounts.items() if name in available}
        assignments = ", ".join([
            *(f"{name}={name}+:{name}" for name in updates),
            "payer_count=GREATEST(payer_count,:payer_count)",
        ])
        db.execute(text(
            f"UPDATE `{bucket_table}` SET {assignments} "
            "WHERE session_id=:session_id AND bucket_index=:bucket_index"
        ), {**bucket_keys, **updates, "payer_count": bucket_size or 0})
    elif archive:
        from .tables import live_session_15m_stats_table_name

        bucket_table = live_session_15m_stats_table_name(target.month)
        values = dict(
            **bucket_keys, room_id=event.room_id, month=target.month, start_time=target.start_time,
            end_time=end, payer_count=bucket_size or 0, gift=0, guard=0, super_chat=0,
            blind_box_count=0, blind_box_profit=0, danmaku_count=0, sample_count=0,
        )
        values.update(amounts)
        assignments = ", ".join([
            *(f"{name}={name}+:{name}" for name in amounts),
            "payer_count=GREATEST(payer_count,:payer_count)",
        ])
        db.execute(text(
            f"INSERT INTO `{bucket_table}` ({', '.join(values)}) "
            f"VALUES ({', '.join(':' + name for name in values)}) ON DUPLICATE KEY UPDATE "
            f"{assignments}"
        ), values)
    else:
        bucket = LiveSession15mStats
        payer_count = bucket_size or 0
        db.execute(insert(bucket).values(
            **bucket_keys, **amounts, room_id=event.room_id, month=target.month,
            start_time=target.start_time, end_time=end, payer_count=payer_count,
            emoticon_danmaku_count=0, danmaku_user_count=0 if danmaku_metrics.covered(target.start_time) else None,
        ).on_duplicate_key_update([
            # MySQL evaluates assignments in order. Inspect the row before adding the first payment.
            ("end_time", case((has_bucket_metrics(bucket), func.greatest(bucket.end_time, end)), else_=end)),
            *((name, getattr(bucket, name) + amount) for name, amount in amounts.items()),
            ("payer_count", func.greatest(bucket.payer_count, payer_count)),
        ]))
    if archive and bucket_size:
        remember(db, "payer", {f"vr:payer:bucket:{target.session_id}:{target.bucket_index}": bucket_size})


def _daily_table(month):
    return (RoomLiveStats.__tablename__ if is_current_month(month)
            else ensure_room_live_stats_archive_table(month))


def _project_metrics(event, month):
    """The journal retries this phase even when the business commit already succeeded."""
    day_table = _daily_table(month)
    shares = event.whale_shares or ((event.uid, event.coins),)
    uids = tuple(sorted({uid for uid, _ in shares if uid > 0}))
    with Session.begin() as db:
        receipt = db.get(PaymentReceipt, event.token, with_for_update=True)
        base_pending = receipt.metrics_pending
        target = event.target if receipt.attachment_metrics_pending else None
        if not base_pending and target is None:
            return

        registration = None
        if uids:
            registration = register_payer(
                event.room_id, target.session_id if target else None, target.bucket_index if target else None,
                uids, event.event_time.date(), month, steel_coin=bool(base_pending and event.steel),
                strict=True, payment_token=event.token,
            )
        if target is not None:
            if registration:
                _attach(db, event, {}, registration.session.size, registration.bucket.size)
            receipt.attachment_metrics_pending = 0
        if not base_pending:
            return

        record_whale_revenue(event.room_id, month, event.uid, event.coins, event.token,
                             event.category, strict=True, shares=event.whale_shares)
        if registration:
            if registration.monthly.size is not None:
                _upsert(db, RoomStatsMonthly, {"room_id": event.room_id, "month": month}, {},
                        {"payer_count": registration.monthly.size})
            steel = registration.steel_coin
            _add_daily(db, event, day_table, 0, registration.daily.size,
                       steel.size if steel and not steel.legacy else None)
            if steel and steel.legacy and steel.added:
                db.execute(text(
                    f"UPDATE `{day_table}` SET steel_coin_count=steel_coin_count+1 "
                    "WHERE room_id=:room AND date=:day"
                ), {"room": event.room_id, "day": event.event_time.date()})
        if day_table != RoomLiveStats.__tablename__:
            remember_days(db, day_table, [(event.room_id, event.event_time.date())])
            remember_month_payers(db, day_table, month, *month_range(month), room_id=event.room_id)
            if event.steel:
                remember_legacy_steel(db, day_table, [event.event_time.date()])
        receipt.metrics_pending = 0


def persist_payment(event: Payment) -> bool:
    """Return true for a receipt owned by this event, including a committed retry."""
    month = event.event_time.strftime("%Y%m")
    day_table = _daily_table(month)
    sc_table = SuperChatLog.__tablename__
    if event.sc_log and day_table != RoomLiveStats.__tablename__:
        sc_table = ensure_sc_archive_table(month)
    if event.target is not None and not is_current_month(event.target.month):
        if sc_log_table_exists(live_session_table_name(event.target.month)):
            ensure_live_session_15m_stats_archive_table(event.target.month)
    value = money(event.category, Decimal(event.coins).scaleb(-3))
    amounts = {event.category: value}
    if event.blind_count:
        amounts.update(blind_box_count=event.blind_count, blind_box_profit=event.blind_profit)

    with Session.begin() as db:
        receipt = db.get(PaymentReceipt, event.token, with_for_update=True)
        is_new = receipt is None
        if is_new:
            if not _claim(db, event):
                return False
            receipt = PaymentReceipt(token=event.token, attached=0, metrics_pending=1,
                                     attachment_metrics_pending=0)
            db.add(receipt)
        if event.target is not None and not receipt.attached:
            # Duration accounting also takes the session lock before touching day rows.
            _attach(db, event, amounts, None, None)
            receipt.attached = 1
            receipt.attachment_metrics_pending = 1
        if is_new:
            _upsert(db, RoomStatsMonthly, {"room_id": event.room_id, "month": month}, {event.category: value},
                    emoticon_danmaku_count=0)
            _add_daily(db, event, day_table, value, None, None)
            if event.blind_count:
                _upsert(db, RoomBlindBoxMonthly, {"room_id": event.room_id, "month": month},
                        {"blind_box_count": event.blind_count, "blind_box_profit": event.blind_profit})
            if event.sc_log:
                db.execute(text(
                    f"INSERT INTO `{sc_table}` (room_id, uid, uname, price, message, send_time) "
                    "VALUES (:room, :uid, :name, :price, :message, :at)"
                ), {"room": event.room_id, "uid": event.uid, "price": value, "at": event.event_time,
                    "name": event.sc_log[0], "message": event.sc_log[1]})
        needs_metrics = receipt.metrics_pending or (event.target is not None and receipt.attachment_metrics_pending)
    if needs_metrics:
        _project_metrics(event, month)
    notify_history_change(month)
    if event.target and event.target.month != month:
        notify_history_change(event.target.month)
    return True
