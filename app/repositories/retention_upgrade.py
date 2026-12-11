"""Reconcile live Redis details issued under the former 30-day retention policy."""

import datetime
import re

from sqlalchemy import bindparam, inspect, or_, select, text, update

from ..models import LiveSession
from ..models.recovery import MetricArchiveReceipt
from ..redis_retention import LEGACY_DETAIL_SECONDS
from .metric_archive import _utc_end, remember_closed_sessions


_MARKER = "policy:session-month-72h"
_BATCH = 500


def _backfill_closed_sessions(factory):
    with factory() as db:
        tables = inspect(db.connection()).get_table_names()
    # Older collectors only scheduled session/bucket payer and bucket sender expiry
    # at physical month archive. Closed rows in the hot table may have no receipts.
    after = 0
    while True:
        with factory.begin() as db:
            parents = db.execute(select(LiveSession.id, LiveSession.payer_count, LiveSession.end_time)
                                 .where(LiveSession.id > after, LiveSession.end_time.is_not(None))
                                 .order_by(LiveSession.id).limit(_BATCH).with_for_update()).all()
            if not parents:
                break
            remember_closed_sessions(db, parents, "live_session_15m_stats")
            after = parents[-1].id

    return sorted((t for t in tables if re.fullmatch(r"live_session_[0-9]{6}", t)), reverse=True)


def reconcile_previous_policy(factory):
    receipt = MetricArchiveReceipt
    with factory() as db:
        marker = db.get(receipt, _MARKER)
        revision = marker.revision if marker else 0
    if revision >= 2:
        return
    archives = _backfill_closed_sessions(factory) if revision == 0 else []
    cutoff = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None) - datetime.timedelta(
        seconds=LEGACY_DETAIL_SECONDS)
    candidates = select(receipt.scope).where(or_(receipt.archived_at >= cutoff, receipt.pending == 1))
    if revision == 1:
        # Session and month deadlines were already reconciled. Only daily scopes still use 30 days.
        candidates = candidates.where(or_(receipt.scope.startswith("vr:steel:"),
                                          receipt.scope.startswith("vr:payer:day:")))
    after = ""
    while True:
        with factory.begin() as db:
            rows = db.execute(candidates.where(receipt.scope > after)
                              .order_by(receipt.scope).limit(_BATCH)).all()
            if not rows:
                break
            sessions = {}
            archived_scopes = []
            for (scope,) in rows:
                parts = scope.removeprefix("vr:payer:").split(":")
                if parts[0] in ("day", "month") or scope.startswith("vr:steel:"):
                    archived_scopes.append(scope)
                elif parts[0] in ("session", "bucket"):
                    sessions.setdefault(int(parts[1]), []).append(scope)
            if archived_scopes:
                db.execute(update(receipt).where(receipt.scope.in_(archived_scopes)).values(pending=1))
            for table in ("live_session", *archives):
                if not sessions:
                    break
                query = text(f"SELECT id,end_time FROM `{table}` WHERE id IN :ids").bindparams(
                    bindparam("ids", expanding=True))
                for sid, ended_at in db.execute(query, {"ids": tuple(sessions)}):
                    scopes = sessions.pop(sid)
                    if ended_at is not None:
                        db.execute(update(receipt).where(receipt.scope.in_(scopes))
                                   .values(archived_at=_utc_end(ended_at), pending=1))
            after = rows[-1].scope

    with factory.begin() as db:
        db.merge(receipt(scope=_MARKER, kind="policy", revision=2, pending=0,
                         archived_at=datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)))
