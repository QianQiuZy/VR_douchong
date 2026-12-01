"""Preview or apply historical live-duration corrections in the configured database."""

import argparse
import datetime
import json
import re
from collections import defaultdict
from pathlib import Path

from sqlalchemy import MetaData, inspect, select, update

from .. import config
from ..api_cache_store import CacheStore
from ..database import Session, engine
from ..models import LiveSession
from ..repositories.session_duration import (
    actual_extra_days,
    apply_extra_days,
    extra_day_changes,
    previous_violation_status,
)
from ..repositories.tables import month_str


_VIOLATION = re.compile(
    r"\[(?:LiveWarning\] broadcast duration invalid|CutOff\] offline with grace|RoomLock\] forced offline)"
    r" room_id=(\d+) session_id=(\d+)(?: end_time=([0-9-]+ [0-9:]+))?"
)


def read_event_times(paths):
    times = defaultdict(set)
    for path in paths:
        with path.open(encoding="utf-8", errors="replace") as lines:
            for line in lines:
                match = _VIOLATION.search(line)
                if match:
                    try:
                        stamp = datetime.datetime.fromisoformat(match[3] or line[:19])
                    except ValueError:
                        continue
                    times[int(match[1]), int(match[2])].add(stamp)
    return times


def _plan(row, confirmed, events):
    ledger = json.loads(row.duration_ledger or "{}")
    if "days" not in ledger:
        if not row.duration_valid or confirmed or events:
            raise ValueError("缺少有效时长台账")
        return ledger, {}, None
    if row.end_time < row.start_time:
        raise ValueError("下播时间早于开播时间")
    if not row.duration_valid and "segment_start" not in ledger and ledger["days"] and not confirmed:
        raise ValueError("缺少违规片段起点，且场次已有有效时长")
    segment = datetime.datetime.fromisoformat(ledger.get("segment_start", row.start_time.isoformat()))
    resumed = previous_violation_status(row.start_time, ledger)
    if confirmed or any(row.start_time <= stamp < segment for stamp in events):
        resumed = True
    if resumed:
        ledger["resumed_after_violation"] = True
    desired = actual_extra_days(row.start_time, row.end_time, row.duration_valid, ledger)
    uncertain = "旧台账无法区分先前违规与正常复播间隔" if resumed is None else None
    return ledger, desired, uncertain


def backfill(*, apply=False, confirmed=(), event_times=None, emit=print):
    """Process closed sessions in bounded transactions, with the hot row as owner."""
    hot = LiveSession.__table__
    matched = set()
    months = set()
    changed = review = seconds = 0

    def scan(table):
        nonlocal changed, review, seconds
        columns = table.c
        query = select(columns.id, columns.room_id, columns.start_time, columns.end_time,
                       columns.duration_valid, columns.duration_ledger).where(columns.end_time.is_not(None))
        if table is not hot:
            query = query.where(~select(hot.c.id).where(hot.c.id == columns.id).exists())
        last = 0
        while True:
            with Session.begin() as session:
                page = query.where(columns.id > last).order_by(columns.id).limit(250)
                if apply:
                    page = page.with_for_update()
                rows = session.execute(page).all()
                if not rows:
                    break
                last = rows[-1].id
                for row in rows:
                    if row.id in confirmed:
                        matched.add(row.id)
                    try:
                        ledger, desired, reason = _plan(
                            row, row.id in confirmed, (event_times or {}).get((row.room_id, row.id), ()))
                        changes = extra_day_changes(ledger, desired)
                    except (ValueError, TypeError, KeyError, AttributeError) as exc:
                        review += 1
                        emit(f"待核对 room_id={row.room_id} session_id={row.id}：{exc}")
                        continue
                    if reason:
                        review += 1
                        emit(f"待核对 room_id={row.room_id} session_id={row.id}：{reason}")
                    # Also notify on a retry after an interrupted post-commit publication.
                    months.update(day[:7].replace("-", "") for day in desired)
                    if not changes:
                        continue
                    months.update(day[:7].replace("-", "") for day in changes)
                    for day, delta in changes.items():
                        emit(f"room_id={row.room_id} session_id={row.id} date={day} delta_seconds={delta:+d}")
                    changed += 1
                    seconds += sum(changes.values())
                    if apply:
                        apply_extra_days(session, row.room_id, changes)
                        ledger["actual_extra_days"] = desired
                        session.execute(update(table).where(columns.id == row.id).values(
                            duration_ledger=json.dumps(ledger)))
    scan(hot)
    # Discover archives after reading hot rows: a concurrent archive either
    # carries the updated ledger or is processed when we reach its month.
    for name in sorted(inspect(engine).get_table_names()):
        if re.fullmatch(r"live_session_[0-9]{6}", name):
            scan(hot.to_metadata(MetaData(), name=name))
    if apply and config.API_CACHE_ENABLED:
        store = CacheStore()
        try:
            for month in sorted(months - {month_str()}):
                store.mark_history_changed(month)
        finally:
            store.client.close()
    emit(f"{'已应用' if apply else '预览'}：{changed} 场，时长差额 {seconds:+d} 秒，待核对 {review} 场")
    if missing := set(confirmed) - matched:
        raise ValueError(f"未找到已结束场次 {sorted(missing)}")


def main():
    parser = argparse.ArgumentParser(description="预览历史直播时长回填，按房间、场次和自然日输出差额")
    parser.add_argument("--apply", action="store_true", help="将预览差额写入当前业务库")
    parser.add_argument("--resumed-session", type=int, action="append", default=[],
                        help="已核实先违规再沿用同一 ID 复播的历史场次，可重复指定")
    parser.add_argument("--event-log", type=Path, action="append", default=[],
                        help="同一业务库的采集日志，用于识别复播前的违规，可重复指定")
    args = parser.parse_args()
    backfill(apply=args.apply, confirmed=set(args.resumed_session), event_times=read_event_times(args.event_log))


if __name__ == "__main__":
    main()
