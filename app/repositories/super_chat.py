import datetime
import logging

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from ..data_types import money
from ..database import Session
from .history import notify_history_change
from .tables import ensure_sc_archive_table, is_current_month, month_str, sc_log_table_name

logger = logging.getLogger(__name__)


SC_COLUMNS = "id, room_id, uname, uid, send_time, price, message"
# MySQL text collations can equate distinct messages (case, accents, trailing spaces).
SC_SAME_ROW = (
    "h.id = a.id AND h.room_id <=> a.room_id AND h.uid <=> a.uid "
    "AND h.send_time <=> a.send_time AND h.price <=> a.price "
    "AND CAST(h.uname AS BINARY) <=> CAST(a.uname AS BINARY) "
    "AND CAST(h.message AS BINARY) <=> CAST(a.message AS BINARY)"
)


def sc_history_select(month: str, predicate: str, *, by_room: bool = False) -> str:
    """Both sources for a validated month. Only an exact cross-table copy is redundant."""
    archive = sc_log_table_name(month)
    order = "room_id, " if by_room else ""
    return (
        f"SELECT {SC_COLUMNS}, 0 AS sc_source FROM `{archive}` WHERE {predicate} "
        f"UNION ALL SELECT {SC_COLUMNS}, 1 AS sc_source FROM super_chat_log h WHERE {predicate} "
        f"AND NOT EXISTS (SELECT 1 FROM `{archive}` a WHERE {SC_SAME_ROW}) "
        f"ORDER BY {order}send_time, id, sc_source"
    )


def log_super_chat(
    model,
    room_id: int,
    uname: str,
    uid: int,
    price: float,
    content: str,
    send_time: datetime.datetime | None = None,
) -> None:
    session = Session()
    try:
        final_time = send_time or datetime.datetime.now().astimezone().replace(tzinfo=None)
        if final_time.year < 2000:
            final_time = datetime.datetime.now().astimezone().replace(tzinfo=None)
        month_code = month_str(final_time)
        if is_current_month(month_code):
            session.add(model(
                room_id=room_id,
                uname=uname or "",
                uid=int(uid or 0),
                price=money("super_chat", price or 0),
                message=content or "",
                send_time=final_time,
            ))
        else:
            table_name = ensure_sc_archive_table(month_code)
            session.execute(
                text(
                    f"INSERT INTO `{table_name}` "
                    "(room_id, uname, uid, send_time, price, message) "
                    "VALUES (:room_id, :uname, :uid, :send_time, :price, :message)"
                ),
                {
                    "room_id": room_id,
                    "uname": uname or "",
                    "uid": int(uid or 0),
                    "send_time": final_time,
                    "price": money("super_chat", price or 0),
                    "message": content or "",
                },
            )
        session.commit()
        notify_history_change(month_code)
    except SQLAlchemyError as exc:
        session.rollback()
        logger.error(f"[SuperChatLog] 写入失败: {exc}")
    finally:
        try:
            session.close()
        except Exception as close_error:
            logger.exception("[db] session close failed error_type=%s", type(close_error).__name__, exc_info=False)
