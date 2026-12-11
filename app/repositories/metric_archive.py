"""Record successful metric archive versions in their MySQL transaction."""

import datetime

from sqlalchemy import bindparam, case, func, text
from sqlalchemy.dialects.mysql import insert

from ..runtime_state import SHANGHAI


def _utc_end(ended_at):
    if ended_at.tzinfo is None:
        ended_at = ended_at.replace(tzinfo=SHANGHAI)
    return ended_at.astimezone(datetime.timezone.utc).replace(tzinfo=None, microsecond=0)


def remember(db, kind: str, revisions: dict[str, int], *, ended_at=None) -> None:
    at = (_utc_end(ended_at) if ended_at is not None else
          datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None, microsecond=0))
    _store(db, kind, [(key, revision, at) for key, revision in revisions.items()],
           fixed_end=ended_at is not None)


def _store(db, kind, rows, *, fixed_end):
    from ..models.recovery import MetricArchiveReceipt

    table = MetricArchiveReceipt.__table__
    for offset in range(0, len(rows), 500):
        stmt = insert(table).values([
            dict(scope=scope, kind=kind, revision=revision, archived_at=at, pending=1)
            for scope, revision, at in rows[offset:offset + 500]
        ])
        revision = stmt.inserted.revision
        if fixed_end and kind == "payer":
            # Concurrent Redis projections can reach SQL in reverse cardinality order.
            revision = func.greatest(table.c.revision, revision)
        changed = table.c.revision != revision
        if fixed_end:
            changed = changed | (table.c.archived_at != stmt.inserted.archived_at)
        # MySQL evaluates assignments left to right. Compare both old fields first.
        db.execute(stmt.on_duplicate_key_update([
            ("pending", case((changed, 1), else_=table.c.pending)),
            ("archived_at", case((changed, stmt.inserted.archived_at), else_=table.c.archived_at)),
            ("revision", revision),
        ]))


def remember_days(db, table, keys) -> None:
    query = text(
        f"SELECT room_id,date,payer_count,steel_coin_count FROM `{table}` WHERE (room_id,date) IN :keys"
    ).bindparams(bindparam("keys", expanding=True))
    counts = {}
    for offset in range(0, len(keys), 500):
        for room, day, payer, steel in db.execute(query, {"keys": keys[offset:offset + 500]}):
            if payer:
                counts[f"vr:payer:day:{day:%Y%m%d}:{room}"] = payer
            if steel:
                counts[f"vr:steel:{day:%Y%m%d}:{room}"] = steel
    remember(db, "payer", counts)


def remember_month_payers(db, table, month, start, end, *, room_id=None) -> None:
    predicate = "AND m.room_id = :room" if room_id is not None else ""
    rows = db.execute(text(
        "SELECT m.room_id,m.payer_count FROM room_stats_monthly m "
        "WHERE m.month=:month AND m.payer_count > 0 "
        f"{predicate} AND EXISTS (SELECT 1 FROM `{table}` a WHERE a.room_id=m.room_id) "
        "AND NOT EXISTS (SELECT 1 FROM room_live_stats h WHERE h.room_id=m.room_id "
        "AND h.date >= :start AND h.date < :end)"
    ), {"month": month, "start": start, "end": end, "room": room_id})
    remember(db, "payer", {f"vr:payer:month:{month}:{room}": payer for room, payer in rows})


def remember_legacy_steel(db, table, days) -> None:
    """The pre-cutover set belongs to the date across all rooms."""
    rows = db.execute(text(
        f"SELECT a.date,SUM(a.steel_coin_count) FROM `{table}` a WHERE a.date IN :days "
        "AND NOT EXISTS (SELECT 1 FROM room_live_stats h WHERE h.date=a.date) "
        "GROUP BY a.date HAVING SUM(a.steel_coin_count)>0"
    ).bindparams(bindparam("days", expanding=True)), {"days": tuple(set(days))})
    remember(db, "payer", {f"vr:steel:{day:%Y%m%d}": int(count) for day, count in rows})


def remember_closed_sessions(db, parents, bucket_table):
    """Parent locks serialize close, archive and late projections for the same session."""
    ends = {}
    payers = []
    messages = []
    for sid, payer_count, ended_at in parents:
        ends[sid] = _utc_end(ended_at)
        if payer_count:
            payers.append((f"vr:payer:session:{sid}", payer_count, ends[sid]))
    if ends and bucket_table:
        query = text(
            f"SELECT session_id,bucket_index,payer_count,danmaku_count FROM `{bucket_table}` "
            "WHERE session_id IN :ids AND (payer_count > 0 OR danmaku_count > 0)"
        ).bindparams(bindparam("ids", expanding=True))
        for sid, index, count, total in db.execute(query, {"ids": tuple(ends)}):
            if count:
                payers.append((f"vr:payer:bucket:{sid}:{index}", count, ends[sid]))
            if total:
                messages.append((f"bucket:{sid}:{index}", total, ends[sid]))
    _store(db, "payer", payers, fixed_end=True)
    _store(db, "bucket", messages, fixed_end=True)
