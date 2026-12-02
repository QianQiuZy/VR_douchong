"""Monthly archive maintenance service.

Owns the four archive migrations that Todo 5 extracts out of ``gift.py``:

* :func:`archive_super_chat_log`
* :func:`archive_live_session_15m_stats`
* :func:`archive_live_session`
* :func:`archive_room_live_stats`
* :func:`archive_attention` (scheduler-only; never called by the CLI)
"""

from __future__ import annotations

import datetime
import logging

from sqlalchemy import bindparam, inspect, text
from sqlalchemy.exc import SQLAlchemyError

from . import runtime_state
from .danmaku_metrics import COLUMNS
from .database import Session, engine, ensure_nullable_daily_attention
from .repositories.history import notify_history_change
from .repositories.super_chat import SC_COLUMNS, SC_SAME_ROW
from .repositories.tables import (
    ensure_attention_archive_table,
    ensure_live_session_15m_stats_archive_table,
    ensure_live_session_archive_table,
    ensure_room_live_stats_archive_table,
    ensure_sc_archive_table,
    month_range,
    month_str,
    normalize_month_code,
)

logger = logging.getLogger(__name__)


def archive_room_entry_log(target_month: str | None = None) -> int:
    from .repositories.entries import archive_entries

    return archive_entries(target_month)


def _archive_columns(table_name: str, candidates: tuple[str, ...]) -> list[str]:
    try:
        available = {column.get("name") for column in inspect(engine).get_columns(table_name)}
    except SQLAlchemyError:
        return list(candidates)
    return [name for name in candidates if name in available]


def _session_archive_projection(columns: list[str], prefix: str = "") -> str:
    return ", ".join(
        f"ROUND(CAST({prefix}`avg_concurrency` AS DECIMAL(24,10)), 2) AS `avg_concurrency`"
        if name == "avg_concurrency" else f"{prefix}`{name}`"
        for name in columns
    )


def archive_super_chat_log(target_month: str | None = None) -> int:
    """
    将 super_chat_log 中历史月份数据迁移到归档表。
    - target_month: 指定归档月份（YYYYMM）；None 表示归档所有早于当前月的数据
    返回已在归档表核实后从主表移除的记录数。
    """
    current_month = month_str()
    start_current, _ = month_range(current_month)
    cutoff_dt = datetime.datetime.combine(start_current, datetime.time.min)

    months: list[str] = []
    if target_month:
        normalized = normalize_month_code(target_month)
        if not normalized:
            logger.error(f"[SuperChatLog] 归档月份格式非法: {target_month}")
            return 0
        if normalized == current_month:
            logger.info("[SuperChatLog] 当前月不归档，跳过")
            return 0
        months = [normalized]
    else:
        session = Session()
        try:
            rows = session.execute(
                text(
                    "SELECT DATE_FORMAT(send_time, '%Y%m') AS m "
                    "FROM super_chat_log "
                    "WHERE send_time < :cutoff "
                    "GROUP BY m"
                ),
                {"cutoff": cutoff_dt},
            ).fetchall()
            for (m,) in rows:
                normalized = normalize_month_code(m)
                if normalized and normalized != current_month:
                    months.append(normalized)
        except SQLAlchemyError as e:
            logger.error(f"[SuperChatLog] 读取待归档月份失败: {e}")
            return 0
        finally:
            session.close()

    if not months:
        return 0

    moved_total = 0
    for month_code in sorted(set(months)):
        start_date, end_date = month_range(month_code)
        start_dt = datetime.datetime.combine(start_date, datetime.time.min)
        end_dt = datetime.datetime.combine(end_date, datetime.time.min)
        table_name = ensure_sc_archive_table(month_code)
        bounds = {"start": start_dt, "end": end_dt}
        try:
            with engine.begin() as conn:
                conn.execute(
                    text(
                        f"INSERT INTO `{table_name}` ({SC_COLUMNS}) "
                        f"SELECT {SC_COLUMNS} FROM super_chat_log "
                        "WHERE send_time >= :start AND send_time < :end "
                        f"ON DUPLICATE KEY UPDATE id = `{table_name}`.id"
                    ),
                    bounds,
                )
                removed = conn.execute(
                    text(
                        f"DELETE h FROM super_chat_log h JOIN `{table_name}` a ON {SC_SAME_ROW} "
                        "WHERE h.send_time >= :start AND h.send_time < :end"
                    ),
                    bounds,
                ).rowcount
                conflicts = conn.execute(
                    text(
                        f"SELECT COUNT(*) FROM super_chat_log h JOIN `{table_name}` a ON h.id = a.id "
                        "WHERE h.send_time >= :start AND h.send_time < :end "
                        f"AND NOT ({SC_SAME_ROW})"
                    ),
                    bounds,
                ).scalar_one()
            moved_total += removed
            if removed:
                notify_history_change(month_code)
                logger.info("[SuperChatLog] 已归档 %s，已核实并移出主表 %d 条", month_code, removed)
            if conflicts:
                logger.warning("[SuperChatLog] 归档 %s 有 %d 条 ID 冲突，两边明细均已保留", month_code, conflicts)
        except SQLAlchemyError as e:
            logger.error(f"[SuperChatLog] 归档失败 {month_code}: {e}")
    return moved_total


def closed_session_ids(end_time_before: datetime.datetime) -> tuple[int, ...]:
    with Session() as session:
        query = "SELECT id FROM live_session WHERE month < :current_month AND end_time < :cutoff"
        params = {"current_month": month_str(), "cutoff": end_time_before}
        blocked = tuple(runtime_state.DANMAKU_RECOVERY_ROOMS)
        if blocked:
            statement = text(query + " AND room_id NOT IN :rooms").bindparams(bindparam("rooms", expanding=True))
            params["rooms"] = blocked
        else:
            statement = text(query)
        rows = session.execute(statement, params).scalars()
        return tuple(int(session_id) for session_id in rows)


def archive_live_session(
    target_month: str | None = None,
    *,
    end_time_before: datetime.datetime | None = None,
    session_ids: tuple[int, ...] | None = None,
) -> int:
    """
    将 live_session 中历史月份数据迁移到归档表。
    - target_month: 指定归档月份（YYYYMM）；None 表示归档所有早于当前月的数据
    返回迁移的记录数（预估）。
    """
    # Keep the child rows available while their parent remains in the hot table.
    if session_ids is not None and not session_ids:
        return 0
    archive_live_session_15m_stats(target_month, end_time_before=end_time_before, session_ids=session_ids)
    current_month = month_str()
    months: list[str] = []
    if target_month:
        normalized = normalize_month_code(target_month)
        if not normalized:
            logger.error(f"[LiveSession] 归档月份格式非法: {target_month}")
            return 0
        if normalized == current_month:
            logger.info("[LiveSession] 当前月不归档，跳过")
            return 0
        months = [normalized]
    else:
        session = Session()
        try:
            rows = session.execute(
                text(
                    "SELECT DISTINCT month "
                    "FROM live_session "
                    "WHERE month < :current_month"
                ),
                {"current_month": current_month},
            ).fetchall()
            for (m,) in rows:
                normalized = normalize_month_code(m)
                if normalized and normalized != current_month:
                    months.append(normalized)
        except SQLAlchemyError as e:
            logger.error(f"[LiveSession] 读取待归档月份失败: {e}")
            return 0
        finally:
            session.close()

    if not months:
        return 0

    moved_total = 0
    for month_code in sorted(set(months)):
        table_name = ensure_live_session_archive_table(month_code)
        params: dict[str, str | datetime.datetime | tuple[int, ...]] = {"month": month_code}
        predicate = "month = :month AND end_time IS NOT NULL AND COALESCE(danmaku_status, '') <> 'pending'"
        child_predicate = "stats.month = :month AND parent.month = :month AND parent.end_time IS NOT NULL"
        if end_time_before is not None:
            params["cutoff"] = end_time_before
            predicate += " AND end_time < :cutoff"
            child_predicate += " AND parent.end_time < :cutoff"
        if session_ids is not None:
            params["session_ids"] = session_ids
            predicate += " AND id IN :session_ids"
            child_predicate += " AND parent.id IN :session_ids"
        try:
            has_child_table = inspect(engine).has_table("live_session_15m_stats")
            with engine.begin() as conn:
                columns = _archive_columns(
                    table_name,
                    (
                        "id", "room_id", "start_time", "end_time", "title", "gift", "guard",
                        "super_chat", "month", "blind_box_count", "blind_box_profit", "danmaku_count",
                        "captain_danmaku_count", "admiral_danmaku_count",
                        "governor_danmaku_count", "normal_danmaku_count",
                        "payer_count", "start_guard_1", "start_guard_2", "start_guard_3",
                        "start_fans_count", "start_attention", "end_guard_1", "end_guard_2",
                        "end_guard_3", "end_fans_count", "end_attention", "avg_concurrency",
                        "max_concurrency", "duration_valid", "duration_ledger", "emoticon_danmaku_count", *COLUMNS,
                    ),
                )
                # A pre-upgrade archive cannot carry newly collected metrics.
                # Keep those rows readable in the hot table without changing archive DDL.
                for name in (*COLUMNS, "emoticon_danmaku_count"):
                    if name not in columns:
                        predicate += f" AND `{name}` IS NULL"
                        child_predicate += f" AND parent.`{name}` IS NULL"
                parent_ids = conn.execute(
                    text(f"SELECT id FROM `live_session` WHERE {predicate} FOR UPDATE"), params,
                ).scalars().all()
                if not parent_ids:
                    continue
                if has_child_table:
                    child_count = conn.execute(
                        text(
                            "SELECT COUNT(1) FROM `live_session_15m_stats` AS stats "
                            "JOIN `live_session` AS parent ON parent.id = stats.session_id "
                            f"WHERE {child_predicate}"
                        ),
                        params,
                    ).scalar()
                    if child_count:
                        logger.error(
                            "[LiveSession] 子表归档未完成，跳过父表删除 month=%s rows=%s",
                            month_code,
                            child_count,
                        )
                        continue
                count = len(parent_ids)
                quoted_columns = ", ".join(f"`{name}`" for name in columns)
                update_columns = ", ".join(
                    f"`{name}` = incoming.`{name}`" for name in columns if name != "id"
                )
                conn.execute(
                    text(
                        f"INSERT INTO `{table_name}` ({quoted_columns}) "
                        "SELECT incoming.* FROM ("
                        f"SELECT {_session_archive_projection(columns)} FROM `live_session` "
                        f"WHERE {predicate}) AS incoming "
                        f"ON DUPLICATE KEY UPDATE {update_columns}"
                    ),
                    params,
                )
                conn.execute(
                    text(
                        "DELETE FROM `live_session` "
                        f"WHERE {predicate}"
                    ),
                    params,
                )
                moved_total += int(count or 0)
            notify_history_change(month_code)
            logger.info(f"[LiveSession] 已归档 {month_code}，记录数 ~{count}")
        except SQLAlchemyError as e:
            logger.error(f"[LiveSession] 归档失败 {month_code}: {e}")
    return moved_total


def archive_live_session_15m_stats(
    target_month: str | None = None,
    *,
    end_time_before: datetime.datetime | None = None,
    session_ids: tuple[int, ...] | None = None,
) -> int:
    """Archive closed session-relative 15-minute rows before their parents."""
    if session_ids is not None and not session_ids:
        return 0
    current_month = month_str()
    cutoff_filter = " AND COALESCE(parent.danmaku_status, '') <> 'pending'"
    if end_time_before is not None:
        cutoff_filter += " AND parent.end_time < :cutoff"
    month_params: dict[str, str | datetime.datetime | tuple[int, ...]] = {"current_month": current_month}
    if end_time_before is not None:
        month_params["cutoff"] = end_time_before
    if session_ids is not None:
        cutoff_filter += " AND parent.id IN :session_ids"
        month_params["session_ids"] = session_ids
    months: list[str] = []
    if target_month:
        normalized = normalize_month_code(target_month)
        if not normalized:
            logger.error(f"[LiveSession15m] 归档月份格式非法: {target_month}")
            return 0
        if normalized == current_month:
            logger.info("[LiveSession15m] 当前月不归档，跳过")
            return 0
        months = [normalized]
    else:
        session = Session()
        try:
            rows = session.execute(
                text(
                    "SELECT DISTINCT stats.month "
                    "FROM live_session_15m_stats AS stats "
                    "JOIN live_session AS parent ON parent.id = stats.session_id "
                    "WHERE stats.month < :current_month "
                    "AND parent.month = stats.month "
                    "AND parent.end_time IS NOT NULL"
                    f"{cutoff_filter}"
                ),
                month_params,
            ).fetchall()
            for (month_code,) in rows:
                normalized = normalize_month_code(month_code)
                if normalized and normalized != current_month:
                    months.append(normalized)
        except SQLAlchemyError as exc:
            logger.error(f"[LiveSession15m] 读取待归档月份失败: {exc}")
            return 0
        finally:
            session.close()

    moved_total = 0
    for month_code in sorted(set(months)):
        table_name = ensure_live_session_15m_stats_archive_table(month_code)
        params: dict[str, str | datetime.datetime | tuple[int, ...]] = {"month": month_code}
        if end_time_before is not None:
            params["cutoff"] = end_time_before
        if session_ids is not None:
            params["session_ids"] = session_ids
        try:
            with engine.begin() as conn:
                conn.execute(
                    text(
                        "SELECT parent.id FROM `live_session` AS parent WHERE parent.month = :month "
                        f"AND parent.end_time IS NOT NULL{cutoff_filter} FOR UPDATE"
                    ),
                    params,
                ).all()
                predicate = (
                    "stats.month = :month AND parent.month = :month "
                    "AND parent.end_time IS NOT NULL"
                    f"{cutoff_filter}"
                )
                columns = _archive_columns(
                    table_name,
                    (
                        "session_id", "bucket_index", "room_id", "month", "start_time", "end_time",
                        "gift", "guard", "super_chat", "blind_box_count", "blind_box_profit",
                        "danmaku_count", "captain_danmaku_count", "admiral_danmaku_count",
                        "governor_danmaku_count", "normal_danmaku_count", "avg_concurrency",
                        "max_concurrency", "sample_count", "payer_count", "danmaku_user_count",
                        "emoticon_danmaku_count", "concurrency_total",
                    ),
                )
                for name in ("danmaku_user_count", "emoticon_danmaku_count"):
                    if name not in columns:
                        predicate += f" AND stats.{name} IS NULL"
                count = conn.execute(
                    text(
                        "SELECT COUNT(1) FROM `live_session_15m_stats` AS stats "
                        "JOIN `live_session` AS parent ON parent.id = stats.session_id "
                        f"WHERE {predicate}"
                    ),
                    params,
                ).scalar()
                if not count:
                    continue
                # Older writers could recreate a danmaku-only hot row after
                # this bucket was archived. A differing hot row could also be
                # a legitimate full correction; never guess which one it is.
                # Lock both copies and preserve the entire month on conflict.
                differences = " OR ".join(
                    f"NOT (stats.`{name}` <=> archived.`{name}`)"
                    for name in columns if name not in {"session_id", "bucket_index"}
                )
                conflicts = conn.execute(
                    text(
                        "SELECT stats.session_id, stats.bucket_index "
                        "FROM `live_session_15m_stats` AS stats "
                        "JOIN `live_session` AS parent ON parent.id = stats.session_id "
                        f"JOIN `{table_name}` AS archived "
                        "ON archived.session_id = stats.session_id "
                        "AND archived.bucket_index = stats.bucket_index "
                        f"WHERE {predicate} AND ({differences}) LIMIT 10 FOR UPDATE"
                    ),
                    params,
                ).all()
                if conflicts:
                    logger.error(
                        "[LiveSession15m] 主表与归档同键分桶内容不一致，保留两侧并暂缓本月归档 "
                        "month=%s sample_keys=%s；请先只读核对来源",
                        month_code,
                        [tuple(row) for row in conflicts],
                    )
                    continue
                quoted_columns = ", ".join(f"`{name}`" for name in columns)
                selected_columns = _session_archive_projection(columns, "stats.")
                conn.execute(
                    text(
                        f"INSERT INTO `{table_name}` ({quoted_columns}) "
                        f"SELECT {selected_columns} FROM `live_session_15m_stats` AS stats "
                        "JOIN `live_session` AS parent ON parent.id = stats.session_id "
                        f"WHERE {predicate} ON DUPLICATE KEY UPDATE session_id=stats.session_id"
                    ),
                    params,
                )
                conn.execute(
                    text(
                        "DELETE stats FROM `live_session_15m_stats` AS stats "
                        "JOIN `live_session` AS parent ON parent.id = stats.session_id "
                        f"WHERE {predicate}"
                    ),
                    params,
                )
                moved_total += int(count or 0)
            notify_history_change(month_code)
            logger.info(f"[LiveSession15m] 已归档 {month_code}，记录数 ~{count}")
        except SQLAlchemyError as exc:
            logger.error(f"[LiveSession15m] 归档失败 {month_code}: {exc}")
    return moved_total


def archive_room_live_stats(target_month: str | None = None) -> int:
    """
    将 room_live_stats 中历史月份数据迁移到归档表。
    - target_month: 指定归档月份（YYYYMM）；None 表示归档所有早于当前月的数据
    返回迁移的记录数（预估）。
    """
    current_month = month_str()
    start_current, _ = month_range(current_month)
    cutoff_dt = datetime.datetime.combine(start_current, datetime.time.min)

    months: list[str] = []
    if target_month:
        normalized = normalize_month_code(target_month)
        if not normalized:
            logger.error(f"[RoomLiveStats] 归档月份格式非法: {target_month}")
            return 0
        if normalized == current_month:
            logger.info("[RoomLiveStats] 当前月不归档，跳过")
            return 0
        months = [normalized]
    else:
        session = Session()
        try:
            rows = session.execute(
                text(
                    "SELECT DATE_FORMAT(date, '%Y%m') AS m "
                    "FROM room_live_stats "
                    "WHERE date < :cutoff "
                    "GROUP BY m"
                ),
                {"cutoff": cutoff_dt},
            ).fetchall()
            for (m,) in rows:
                normalized = normalize_month_code(m)
                if normalized and normalized != current_month:
                    months.append(normalized)
        except SQLAlchemyError as e:
            logger.error(f"[RoomLiveStats] 读取待归档月份失败: {e}")
            return 0
        finally:
            session.close()

    if not months:
        return 0

    moved_total = 0
    for month_code in sorted(set(months)):
        start_date, end_date = month_range(month_code)
        start_dt = datetime.datetime.combine(start_date, datetime.time.min)
        end_dt = datetime.datetime.combine(end_date, datetime.time.min)
        table_name = ensure_room_live_stats_archive_table(month_code)
        try:
            with engine.begin() as conn:
                rows = conn.execute(
                    text(
                        "SELECT room_id FROM `room_live_stats` "
                        "WHERE date >= :start AND date < :end FOR UPDATE"
                    ),
                    {"start": start_dt, "end": end_dt},
                ).all()
                if not rows:
                    continue
                columns = _archive_columns(
                    table_name,
                    ("room_id", "date", "duration", "invalid_live_seconds", "gift", "guard", "super_chat", "payer_count", "steel_coin_count"),
                )
                if "invalid_live_seconds" not in columns:
                    logger.error("[RoomLiveStats] 归档表缺少 invalid_live_seconds，保留主表 month=%s", month_code)
                    continue
                quoted_columns = ", ".join(f"`{name}`" for name in columns)
                conn.execute(
                    text(
                        f"INSERT INTO `{table_name}` ({quoted_columns}) "
                        f"SELECT incoming.* FROM (SELECT {quoted_columns} FROM `room_live_stats` "
                        "WHERE date >= :start AND date < :end) AS incoming "
                        "ON DUPLICATE KEY UPDATE "
                        f"duration = `{table_name}`.duration + incoming.duration, "
                        f"invalid_live_seconds = `{table_name}`.invalid_live_seconds "
                        "+ incoming.invalid_live_seconds"
                    ),
                    {"start": start_dt, "end": end_dt},
                )
                conn.execute(
                    text(
                        "DELETE FROM `room_live_stats` "
                        "WHERE date >= :start AND date < :end"
                    ),
                    {"start": start_dt, "end": end_dt},
                )
                moved_total += len(rows)
            notify_history_change(month_code)
            logger.info(f"[RoomLiveStats] 已归档 {month_code}，记录数 ~{len(rows)}")
        except SQLAlchemyError as e:
            logger.error(f"[RoomLiveStats] 归档失败 {month_code}: {e}")
    return moved_total


def archive_attention(target_month: str | None = None) -> int:
    """
    将 attention 中历史月份数据迁移到归档表。
    - target_month: 指定归档月份（YYYYMM）；None 表示归档所有早于当前月的数据
    返回迁移的记录数（预估）。
    """
    current_month = month_str()
    months: list[str] = []
    if target_month:
        normalized = normalize_month_code(target_month)
        if not normalized:
            logger.error(f"[Attention] 归档月份格式非法: {target_month}")
            return 0
        if normalized == current_month:
            logger.info("[Attention] 当前月不归档，跳过")
            return 0
        months = [normalized]
    else:
        session = Session()
        try:
            rows = session.execute(
                text(
                    "SELECT DATE_FORMAT(`date`, '%Y%m') AS m "
                    "FROM attention "
                    "WHERE `date` < DATE_FORMAT(CURDATE(), '%Y-%m-01') "
                    "GROUP BY m"
                )
            ).fetchall()
            for (m,) in rows:
                normalized = normalize_month_code(m)
                if normalized and normalized != current_month:
                    months.append(normalized)
        except SQLAlchemyError as e:
            logger.error(f"[Attention] 读取待归档月份失败: {e}")
            return 0
        finally:
            session.close()

    if not months:
        return 0

    moved_total = 0
    for month_code in sorted(set(months)):
        start_date, end_date = month_range(month_code)
        table_name = ensure_attention_archive_table(month_code)
        try:
            source_columns = {
                col.get("name") for col in inspect(engine).get_columns("attention")
            }
            archive_details = inspect(engine).get_columns(table_name)
            ensure_nullable_daily_attention(table_name, archive_details)
            archive_columns = {col.get("name") for col in archive_details}
            copy_columns = [
                name
                for name in (
                    "room_id",
                    "date",
                    "attention",
                    "guard_1",
                    "guard_2",
                    "guard_3",
                    "fans_count",
                )
                if name in source_columns and name in archive_columns
            ]
            quoted_columns = ", ".join(f"`{name}`" for name in copy_columns)
            update_clause = ", ".join(
                f"`{name}` = COALESCE(incoming.`{name}`, `{table_name}`.`{name}`)"
                if name == "attention" else f"`{name}` = incoming.`{name}`"
                for name in copy_columns
                if name not in ("room_id", "date")
            )
            with engine.begin() as conn:
                count = conn.execute(
                    text(
                        "SELECT COUNT(1) FROM `attention` "
                        "WHERE `date` >= :start_date AND `date` < :end_date"
                    ),
                    {"start_date": start_date, "end_date": end_date},
                ).scalar()
                if not count:
                    continue
                conn.execute(
                    text(
                        f"INSERT INTO `{table_name}` ({quoted_columns}) "
                        f"SELECT {quoted_columns} "
                        "FROM `attention` AS incoming "
                        "WHERE incoming.`date` >= :start_date AND incoming.`date` < :end_date "
                        f"ON DUPLICATE KEY UPDATE {update_clause}"
                    ),
                    {"start_date": start_date, "end_date": end_date},
                )
                conn.execute(
                    text(
                        "DELETE FROM `attention` "
                        "WHERE `date` >= :start_date AND `date` < :end_date"
                    ),
                    {"start_date": start_date, "end_date": end_date},
                )
                moved_total += int(count or 0)
            notify_history_change(month_code)
            logger.info(f"[Attention] 已归档 {month_code}，记录数 ~{count}")
        except SQLAlchemyError as e:
            logger.error(f"[Attention] 归档失败 {month_code}: {e}")
    return moved_total
