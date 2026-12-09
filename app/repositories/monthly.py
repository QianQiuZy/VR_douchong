import logging
import random
import time

from sqlalchemy import case, func, or_
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.exc import SQLAlchemyError

from .. import DanmakuCounts
from ..data_types import money
from ..database import Session
from .danmaku import claim_replay, upsert_fields
from .history import notify_history_change

logger = logging.getLogger(__name__)


def add_room_stats_amounts(model, room_id: int, month: str, gift: float = 0.0, guard: float = 0.0, super_chat: float = 0.0) -> None:
    gift = money("gift", gift)
    guard = money("guard", guard)
    super_chat = money("super_chat", super_chat)
    if not gift and not guard and not super_chat:
        return
    for attempt in range(1, 7):
        session = Session()
        try:
            stmt = insert(model).values(
                room_id=room_id, month=month, gift=gift, guard=guard, super_chat=super_chat,
                payer_count=0, emoticon_danmaku_count=0,
            ).on_duplicate_key_update(
                gift=model.gift + gift,
                guard=model.guard + guard,
                super_chat=model.super_chat + super_chat,
            )
            session.execute(stmt)
            session.commit()
            notify_history_change(month)
            return
        except SQLAlchemyError as exc:
            session.rollback()
            err = getattr(exc, "orig", None)
            code = getattr(err, "args", [None])[0] if err else None
            if code in (1205, 1213):
                sleep = 0.05 * (2 ** (attempt - 1)) + random.uniform(0, 0.1)
                logger.warning(f"[RoomStatsMonthly] 死锁/锁超时，第 {attempt} 次退避 {sleep:.3f}s；code={code}")
                time.sleep(sleep)
                continue
            logger.error(f"[RoomStatsMonthly] 写入失败（非可重试）: {exc!r} orig={err!r}")
            return
        finally:
            try:
                session.close()
            except Exception as close_error:
                logger.exception("[db] session close failed error_type=%s", type(close_error).__name__, exc_info=False)
    logger.error("[RoomStatsMonthly] 多次重试仍失败，数据可能不完整。")


def set_room_payer_count(model, room_id: int, month: str, count: int) -> None:
    """Persist the Redis cardinality for one room-month payer set."""
    session = Session()
    try:
        stmt = insert(model).values(
            room_id=room_id,
            month=month,
            gift=0.0,
            guard=0.0,
            super_chat=0.0,
            payer_count=int(count),
            emoticon_danmaku_count=0,
        ).on_duplicate_key_update(payer_count=func.greatest(model.payer_count, int(count)))
        session.execute(stmt)
        session.commit()
        notify_history_change(month)
    except SQLAlchemyError as exc:
        session.rollback()
        logger.error("[RoomStatsMonthly] payer_count写入失败 room_id=%s month=%s: %s", room_id, month, exc)
    finally:
        session.close()


def add_danmaku_counts(model, room_id: int, month: str, counts: DanmakuCounts) -> bool:
    if counts.total <= 0 and counts.audience is None:
        return True
    session = Session()
    try:
        if not claim_replay(session, counts):
            return True
        values, updates = upsert_fields(model, counts)
        if counts.audience is not None:
            values["danmaku_status"] = "collecting"
            complete = func.coalesce(model.danmaku_count, 0) + counts.total == counts.audience.total
            archived = model.danmaku_status.in_(("archived", "partial"))
            count_index = next(i for i, (name, _) in enumerate(updates) if name == "danmaku_user_count")
            name, replacement = updates[count_index]
            updates[count_index] = (name, case(
                (archived & ~complete, model.danmaku_user_count), else_=replacement,
            ))
            # It relies on the total before the additive assignment below.
            updates.insert(1, ("danmaku_status", case(
                (or_(~archived, complete, model.danmaku_status.is_(None)), "collecting"),
                else_=model.danmaku_status,
            )))
        stmt = insert(model).values(
            room_id=room_id, month=month, gift=0.0, guard=0.0, super_chat=0.0,
            payer_count=0, **values,
        ).on_duplicate_key_update(updates)
        session.execute(stmt)
        session.commit()
        notify_history_change(month)
        return True
    except SQLAlchemyError as exc:
        session.rollback()
        logger.error(
            "[RoomStatsMonthly] 弹幕写入失败 room_id=%s month=%s: %s",
            room_id,
            month,
            exc,
        )
        return False
    finally:
        session.close()


def add_blind_box_amounts(model, room_id: int, month: str, count: int = 0, profit: int = 0) -> None:
    if not count and not profit:
        return
    for attempt in range(1, 7):
        session = Session()
        try:
            stmt = insert(model).values(
                room_id=room_id,
                month=month,
                blind_box_count=count,
                blind_box_profit=profit,
            ).on_duplicate_key_update(
                blind_box_count=model.blind_box_count + count,
                blind_box_profit=model.blind_box_profit + profit,
            )
            session.execute(stmt)
            session.commit()
            notify_history_change(month)
            return
        except SQLAlchemyError as exc:
            session.rollback()
            err = getattr(exc, "orig", None)
            code = getattr(err, "args", [None])[0] if err else None
            if code in (1205, 1213):
                sleep = 0.05 * (2 ** (attempt - 1)) + random.uniform(0, 0.1)
                logger.warning(f"[RoomBlindBoxMonthly] 死锁/锁超时，第 {attempt} 次退避 {sleep:.3f}s；code={code}")
                time.sleep(sleep)
                continue
            logger.error(f"[RoomBlindBoxMonthly] 写入失败（非可重试）: {exc!r} orig={err!r}")
            return
        finally:
            try:
                session.close()
            except Exception as close_error:
                logger.exception("[db] session close failed error_type=%s", type(close_error).__name__, exc_info=False)
    logger.error("[RoomBlindBoxMonthly] 多次重试仍失败，数据可能不完整。")
