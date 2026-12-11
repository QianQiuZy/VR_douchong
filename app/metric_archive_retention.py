"""Apply archive deadlines from committed MySQL receipts to Redis."""

import datetime
import logging

import redis
from sqlalchemy import select, tuple_, update

from . import danmaku_metrics, redis_metrics
from .database import Session
from .models.recovery import MetricArchiveReceipt
from .repositories.retention_upgrade import reconcile_previous_policy

logger = logging.getLogger(__name__)
_BATCH = 500


def refresh_retention() -> None:
    """Retry independently of the business archive, using its original timestamp."""
    reconcile_previous_policy(Session)
    receipt = MetricArchiveReceipt
    after = ""
    while True:
        with Session() as db:
            rows = db.execute(select(
                receipt.scope, receipt.kind, receipt.revision, receipt.archived_at,
            ).where(receipt.pending == 1, receipt.scope > after).order_by(receipt.scope).limit(_BATCH)).all()
        if not rows:
            return
        applied = []
        payer_scopes = {}
        for scope, kind, revision, at in rows:
            stamp = int(at.replace(tzinfo=datetime.timezone.utc).timestamp())
            if kind == "payer":
                payer_scopes[scope] = (revision, stamp)
                continue
            try:
                if danmaku_metrics.expire_archived(scope, revision, stamp, ranked=kind == "ranked"):
                    applied.append(scope)
            except redis.RedisError as exc:
                logger.warning("[archive] 弹幕保留期登记待重试 error_type=%s", type(exc).__name__)
        try:
            applied.extend(redis_metrics.expire_archived(payer_scopes))
        except redis.RedisError as exc:
            logger.warning("[archive] 付费保留期登记待重试 error_type=%s", type(exc).__name__)
        if applied:
            done = set(applied)
            with Session.begin() as db:
                versions = [(scope, revision, at) for scope, _, revision, at in rows if scope in done]
                db.execute(update(receipt).where(
                    tuple_(receipt.scope, receipt.revision, receipt.archived_at).in_(versions)
                ).values(pending=0))
        after = rows[-1][0]
