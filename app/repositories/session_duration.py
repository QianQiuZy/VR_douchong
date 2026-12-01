"""Account for broadcast segments within a grace-merged live session."""

import datetime
import json
import logging
from copy import deepcopy

from sqlalchemy import MetaData, inspect, select, update
from sqlalchemy.exc import SQLAlchemyError

from ..database import Session
from .tables import ensure_room_live_stats_archive_table, is_current_month, month_str, room_live_stats_table_name

logger = logging.getLogger(__name__)


def _duration_table(day: datetime.date) -> str:
    month = month_str(datetime.datetime.combine(day, datetime.time.min))
    return "room_live_stats" if is_current_month(month) else ensure_room_live_stats_archive_table(month)


def _stats_table(name: str):
    from ..models import RoomLiveStats

    return RoomLiveStats.__table__.to_metadata(MetaData(), name=name)


def _deduct_day(session, table, room_id: int, day: datetime.date, seconds: int) -> int:
    condition = (table.c.room_id == room_id) & (table.c.date == day)
    duration = session.execute(select(table.c.duration).where(condition).with_for_update()).scalar()
    deducted = min(seconds, int(duration or 0))
    if deducted:
        session.execute(update(table).where(condition).values(duration=table.c.duration - deducted))
    return seconds - deducted


def _adjust_day(session, room_id: int, day: datetime.date, seconds: int, source: str | None = None) -> str:
    if seconds > 0:
        name = _duration_table(day)
        table = _stats_table(name)
        condition = (table.c.room_id == room_id) & (table.c.date == day)
        result = session.execute(update(table).where(condition).values(duration=table.c.duration + seconds))
        if not result.rowcount:
            session.execute(table.insert().values(room_id=room_id, date=day, duration=seconds))
        return name
    else:
        # A month rollover may have moved an earlier contribution to its archive.
        if source is None:
            raise ValueError("duration revocation requires its source table")
        remaining = _deduct_day(session, _stats_table(source), room_id, day, -seconds)
        if remaining and source == "room_live_stats" and not is_current_month(day.strftime("%Y%m")):
            _deduct_day(session, _stats_table(_duration_table(day)), room_id, day, remaining)
        return source


def actual_extra_days(start: datetime.datetime, end: datetime.datetime, valid: bool, ledger: dict) -> dict[str, int]:
    """Seconds to add to eligible time on each calendar day of this session."""
    full_span = ledger.get("resumed_after_violation", False)
    if not full_span:
        if valid:
            return {}
        start = datetime.datetime.fromisoformat(ledger.get("segment_start", start.isoformat()))
    result = {}
    while start < end:
        boundary = min(end, datetime.datetime.combine(start.date() + datetime.timedelta(days=1),
                                                      datetime.time.min))
        day = start.date().isoformat()
        seconds = int((boundary - start).total_seconds())
        if full_span:
            seconds -= sum(ledger["days"].get(day, {}).values())
        if seconds < 0:
            raise ValueError(f"eligible seconds exceed session span on {day}")
        if seconds:
            result[day] = seconds
        start = boundary
    return result


def extra_day_changes(ledger: dict, desired: dict[str, int]) -> dict[str, int]:
    previous = ledger.get("actual_extra_days", {})
    return {day: desired.get(day, 0) - previous.get(day, 0)
            for day in sorted(previous.keys() | desired.keys())
            if desired.get(day, 0) != previous.get(day, 0)}


def _extra_stats_table(session, room_id, day):
    """Use the same month table as the report, including a partially archived month."""
    hot = _stats_table("room_live_stats")
    month = day.strftime("%Y%m")
    name = room_live_stats_table_name(month)
    if is_current_month(month) or not inspect(session.connection()).has_table(name):
        # Creating an archive for one missing day would hide other hot days.
        return hot
    archive = _stats_table(name)
    key = (hot.c.room_id == room_id) & (hot.c.date == day)
    pending = session.execute(select(hot).where(key).with_for_update()).mappings().one_or_none()
    if pending is not None:
        archived_key = (archive.c.room_id == room_id) & (archive.c.date == day)
        exists = session.execute(select(archive.c.room_id).where(archived_key).with_for_update()).first()
        if exists is None:
            # Move this whole pending day atomically. Its eligible-time ledger
            # already knows how to follow a contribution from hot to archive.
            session.execute(archive.insert().values(dict(pending)))
            session.execute(hot.delete().where(key))
        elif pending["invalid_live_seconds"]:
            # Other daily fields follow the usual archive conflict policy.
            session.execute(update(archive).where(archived_key).values(
                invalid_live_seconds=archive.c.invalid_live_seconds + pending["invalid_live_seconds"]))
            session.execute(update(hot).where(key).values(invalid_live_seconds=0))
    return archive


def apply_extra_days(session, room_id: int, changes: dict[str, int]) -> None:
    for day_string, delta in changes.items():
        day = datetime.date.fromisoformat(day_string)
        table = _extra_stats_table(session, room_id, day)
        condition = (table.c.room_id == room_id) & (table.c.date == day)
        if delta < 0:
            condition &= table.c.invalid_live_seconds >= -delta
        updated = session.execute(update(table).where(condition).values(
            invalid_live_seconds=table.c.invalid_live_seconds + delta))
        if not updated.rowcount:
            if delta < 0:
                raise ValueError(f"missing credited live duration for room {room_id} on {day_string}")
            session.execute(table.insert().values(room_id=room_id, date=day, invalid_live_seconds=delta))


def previous_violation_status(start: datetime.datetime, ledger: dict) -> bool | None:
    """A legacy ledger retains only the final segment and all eligible days.

    If earlier segments contributed no time at all, their dropped duration can
    be identified. Mixed eligible time and unrecorded gaps need log evidence.
    """
    if "resumed_after_violation" in ledger:
        return ledger["resumed_after_violation"]
    segment = datetime.datetime.fromisoformat(ledger.get("segment_start", start.isoformat()))
    if segment <= start:
        return False
    if "segment_days" not in ledger:
        return None
    earlier = (sum(sum(values.values()) for values in ledger["days"].values()) -
               sum(sum(values.values()) for values in ledger["segment_days"].values()))
    prefix_seconds = int((segment - start).total_seconds())
    if earlier == 0:
        from ..room_lifecycle import LIVE_SESSION_GRACE_SECONDS

        # A zero-length normal observation followed immediately by a grace
        # resume is otherwise indistinguishable from a short invalid broadcast.
        return True if prefix_seconds > LIVE_SESSION_GRACE_SECONDS else None
    if earlier == prefix_seconds:
        return False
    return None


def account_duration(model, session_id: int, start: datetime.datetime | None = None,
                     end: datetime.datetime | None = None, *, invalidate: bool = False,
                     begin: bool = False, event_time: datetime.datetime | None = None) -> bool:
    """Keep the validity flag, contribution ledger and daily totals in one transaction.

    The end cursor avoids recounting a recorded segment after process recovery.
    ``days`` holds all retained contributions; ``segment_days`` holds only the
    current broadcast's contributions. A grace resume starts a fresh segment,
    so a later warning cannot revoke earlier healthy broadcasts in the same ID.
    """
    for attempt in range(3):
        session = Session()
        try:
            row = session.query(model).filter_by(id=session_id).with_for_update().one()
            ledger = json.loads(row.duration_ledger or '{"days": {}}')
            days = ledger["days"]
            if "resumed_after_violation" not in ledger:
                previous = previous_violation_status(row.start_time, ledger)
                if previous is not None:
                    ledger["resumed_after_violation"] = previous
            segment_days = ledger.setdefault("segment_days", deepcopy(days))
            ledger.setdefault("segment_start", row.start_time.isoformat())
            if invalidate and event_time is not None and event_time < datetime.datetime.fromisoformat(ledger["segment_start"]):
                return False
            changed_months = set()
            if begin:
                if start is None:
                    raise ValueError("a broadcast segment requires a start time")
                if not row.duration_valid:
                    ledger["resumed_after_violation"] = True
                ledger["segment_start"] = start.isoformat()
                ledger.pop("segment_end", None)
                segment_days.clear()
                row.duration_valid = 1
            elif invalidate:
                for day, contributions in segment_days.items():
                    for source, seconds in contributions.items():
                        _adjust_day(session, row.room_id, datetime.date.fromisoformat(day), -seconds, source)
                        days[day][source] -= seconds
                        if days[day][source] == 0:
                            del days[day][source]
                    if not days[day]:
                        del days[day]
                    changed_months.add(day[:7].replace("-", ""))
                segment_days.clear()
                row.duration_valid = 0
            elif end is not None:
                if row.duration_valid and start is not None:
                    current = max(start, datetime.datetime.fromisoformat(ledger["segment_start"]),
                                  datetime.datetime.fromisoformat(ledger.get("end", start.isoformat())))
                    while current < end:
                        boundary = min(end, datetime.datetime.combine(current.date() + datetime.timedelta(days=1), datetime.time.min))
                        seconds = int((boundary - current).total_seconds())
                        if seconds > 0:
                            source = _adjust_day(session, row.room_id, current.date(), seconds)
                            day = current.date().isoformat()
                            for totals in (days, segment_days):
                                contributions = totals.setdefault(day, {})
                                contributions[source] = contributions.get(source, 0) + seconds
                            changed_months.add(current.strftime("%Y%m"))
                        current = boundary
                ledger["end"] = max(end, datetime.datetime.fromisoformat(ledger.get("end", end.isoformat()))).isoformat()
                ledger["segment_end"] = end.isoformat()
            if ledger.get("segment_end") and (not row.duration_valid or ledger.get("resumed_after_violation")):
                settled_end = datetime.datetime.fromisoformat(ledger["segment_end"])
                desired = actual_extra_days(row.start_time, settled_end, row.duration_valid, ledger)
                changes = extra_day_changes(ledger, desired)
                apply_extra_days(session, row.room_id, changes)
                ledger["actual_extra_days"] = desired
                changed_months.update(day[:7].replace("-", "") for day in changes)
            changed_months.add(row.month)
            row.duration_ledger = json.dumps(ledger)
            session.commit()
            from ..api_cache import invalidate_history

            for month in changed_months:
                if not is_current_month(month):
                    invalidate_history(month)
            return True
        except SQLAlchemyError as exc:
            session.rollback()
            logger.warning("[SessionDuration] write failed session_id=%s attempt=%s error_type=%s",
                           session_id, attempt + 1, type(exc).__name__)
            if attempt == 2:
                raise
        finally:
            session.close()
