"""Record successful metric archive versions in their MySQL transaction."""

import datetime

from sqlalchemy import bindparam, case, text
from sqlalchemy.dialects.mysql import insert



def remember(db, kind: str, revisions: dict[str, int]) -> None:
    if not revisions:
        return
    from ..models.recovery import MetricArchiveReceipt

    table = MetricArchiveReceipt.__table__
    now = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None, microsecond=0)
    batch = list(revisions.items())
    for offset in range(0, len(batch), 500):
        values = [
            dict(scope=scope, kind=kind, revision=revision, archived_at=now, pending=1)
            for scope, revision in batch[offset:offset + 500]
        ]
        stmt = insert(table).values(values)
        changed = table.c.revision != stmt.inserted.revision
        db.execute(stmt.on_duplicate_key_update([
            ("archived_at", case((changed, stmt.inserted.archived_at), else_=table.c.archived_at)),
            ("pending", case((changed, 1), else_=table.c.pending)),
            ("revision", stmt.inserted.revision),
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



def remember_sessions(db, month, session_ids, *, has_buckets) -> None:
    scopes = {}
    for sid, count in db.execute(text(
        f"SELECT id,payer_count FROM live_session_{month} WHERE id IN :ids"
    ).bindparams(bindparam("ids", expanding=True)), {"ids": session_ids}):
        if count:
            scopes[f"vr:payer:session:{sid}"] = count
    if has_buckets:
        query = text(
            f"SELECT session_id,bucket_index,payer_count,danmaku_count FROM live_session_15m_stats_{month} "
            "WHERE session_id IN :ids"
        ).bindparams(bindparam("ids", expanding=True))
        bucket_messages = {}
        for sid, index, count, messages in db.execute(query, {"ids": session_ids}):
            if count:
                scopes[f"vr:payer:bucket:{sid}:{index}"] = count
            if messages:
                bucket_messages[f"bucket:{sid}:{index}"] = messages
        remember(db, "bucket", bucket_messages)
    remember(db, "payer", scopes)
