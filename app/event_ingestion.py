"""Bilibili websocket event ingestion backed by canonical runtime state."""

import asyncio
import datetime
import json
import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import ClassVar

from sqlalchemy.exc import SQLAlchemyError

from . import (
    DanmakuCounts,
    PendingDanmaku,
    blivedm,
    config,
    metrics_runtime,
    payment_writer,
    room_lock_events,
    runtime_state,
    ws_metric_sampling,
)
from .live_startup import reported_start
from .metrics_runtime import danmaku_bucket_target, queue_opening_payments
from .blivedm.models.web import PopularityRedPocketV2NewMessage
from .data_types import money, valid_room_id
from .payment_attribution import attribution, upstream_id
from .repositories.payments import Payment, persist_payment
from .repositories.entries import save_entries
from .runtime_state import SHANGHAI
from .ws_event_buffer import FUTURE_TOLERANCE, BucketPayments, BufferSegment

logger = logging.getLogger(__name__)

ENTRY_RELOAD_SECONDS = 3600
ENTRY_WRITE_BATCH_SIZE = 200
ENTRY_QUEUE_SIZE = 10000


def now_local() -> datetime.datetime:
    return datetime.datetime.now(SHANGHAI).replace(tzinfo=None)


def event_datetime(timestamp, received: datetime.datetime) -> datetime.datetime:
    try:
        value = int(timestamp)
        seconds = value / 1000 if value >= 1_000_000_000_000 else value
        result = datetime.datetime.fromtimestamp(seconds, SHANGHAI).replace(tzinfo=None)
        if result.year >= 2000 and result <= received + datetime.timedelta(minutes=5):
            return result.replace(microsecond=result.microsecond // 1000 * 1000)
    except (TypeError, ValueError, OSError, OverflowError):
        pass
    return received.replace(microsecond=received.microsecond // 1000 * 1000)


class EntryMonitor:
    def __init__(self, path: Path):
        self.path = path
        self.names: dict[int, str] = {}
        self.queue: asyncio.Queue[dict] = asyncio.Queue(maxsize=ENTRY_QUEUE_SIZE)
        self.batch: list[dict] = []

    def reload(self) -> bool:
        try:
            with self.path.open(encoding="utf-8-sig") as handle:
                rows = json.load(handle)
            if not isinstance(rows, list):
                raise TypeError("visitor list must be an array")
            names = {}
            for row in rows:
                if not isinstance(row, dict) or set(row) != {"uid", "name"}:
                    raise ValueError("invalid visitor fields")
                uid, name = row["uid"], row["name"]
                if (
                    type(uid) is not int
                    or not 0 < uid < 2**64
                    or not isinstance(name, str)
                    or not name.strip()
                    or uid in names
                ):
                    raise ValueError("invalid or duplicate visitor")
                names[uid] = name.strip()
            self.names = names
            return True
        except (OSError, TypeError, ValueError, UnicodeError) as exc:
            logger.warning(
                "[entry] list reload failed; retaining previous list error_type=%s",
                type(exc).__name__,
            )
            return False

    def receive(self, client, message) -> bool:
        try:
            room_id, uid = int(client.room_id), int(message.uid)
            if (
                int(message.msg_type) != 1
                or uid not in self.names
                or not 0 < room_id < 2**64
            ):
                return False
            owner_uid = runtime_state.ROOM_UIDS.get(room_id)
            # Unknown owner identity cannot safely satisfy the self-entry exclusion.
            if owner_uid is None or uid == owner_uid:
                return False
            event_time = event_datetime(
                getattr(message, "timestamp", None), now_local()
            )
            self.queue.put_nowait(
                {"room_id": room_id, "uid": uid, "event_time": event_time}
            )
            return True
        except asyncio.QueueFull:
            logger.error("[entry] write queue full; entry dropped")
        except (AttributeError, TypeError, ValueError, OverflowError):
            logger.warning("[entry] invalid interaction event")
        return False

    async def reload_scheduler(self) -> None:
        while True:
            await asyncio.sleep(ENTRY_RELOAD_SECONDS)
            await asyncio.to_thread(self.reload)

    def _drain(self) -> None:
        while len(self.batch) < ENTRY_WRITE_BATCH_SIZE:
            try:
                self.batch.append(self.queue.get_nowait())
            except asyncio.QueueEmpty:
                break

    async def _save_batch(self) -> bool:
        try:
            await asyncio.to_thread(save_entries, list(self.batch))
        except SQLAlchemyError as exc:
            logger.error(
                "[entry] write failed; retaining batch error_type=%s",
                type(exc).__name__,
            )
            return False
        for _ in self.batch:
            self.queue.task_done()
        self.batch.clear()
        return True

    async def worker(self) -> None:
        while True:
            if not self.batch:
                self.batch.append(await self.queue.get())
                await asyncio.sleep(0.25)
            self._drain()
            if not await self._save_batch():
                await asyncio.sleep(2)

    async def flush(self) -> None:
        """Best-effort shutdown drain; failed writes remain in memory."""
        self._drain()
        while self.batch:
            if not await self._save_batch():
                return
            self._drain()


entry_monitor = EntryMonitor(config.ENTRY_USERS_JSON_PATH)


class RedPocketMonitor:
    """Ten-minute, process-local announcements; never use the entry SQL queue."""

    def __init__(self):
        self.lock = threading.Lock()
        self.pockets: dict[tuple[int, int], tuple[datetime.datetime, dict]] = {}

    def _prune(self, now: datetime.datetime) -> None:
        for key in [key for key, (start, _) in self.pockets.items()
                    if now >= start + datetime.timedelta(minutes=10)]:
            del self.pockets[key]

    def receive(self, client, message: PopularityRedPocketV2NewMessage) -> bool:
        try:
            room_id, lot_id = client.room_id, message.lot_id
            if any(type(value) is not int or not 0 < value < 2**64 for value in (room_id, lot_id)):
                return False
            kind = message.pocket_type
            if kind is None:
                return False
            count = getattr(message, f"{kind}_num")
            if count is None:
                logger.warning("[red-pocket] 未知上舰红包价格，跳过 room_id=%s price=%s", room_id, message.price)
                return False
            start = datetime.datetime.fromtimestamp(message.start_time, SHANGHAI)
            now = now_local().replace(tzinfo=SHANGHAI)
            if now >= start + datetime.timedelta(minutes=10):
                return False
            record = {"room_id": room_id, "pocket_type": kind, f"{kind}_num": count,
                      "event_time": start.isoformat()}
            with self.lock:
                self._prune(now)
                key = (room_id, lot_id)
                if key in self.pockets:
                    return False
                self.pockets[key] = (start, record)
            return True
        except (AttributeError, KeyError, TypeError, ValueError, OSError, OverflowError):
            logger.warning("[red-pocket] 无效红包事件，跳过")
            return False

    def snapshot(self, now: datetime.datetime) -> list[dict]:
        with self.lock:
            self._prune(now)
            return [record.copy() for _, (start, record) in sorted(
                self.pockets.items(), key=lambda item: (item[1][0], *item[0]), reverse=True,
            ) if start <= now]


red_pocket_monitor = RedPocketMonitor()


COMMON_NOTICE_GIFT_COIN_MAP = {
    "干杯之旅": 10000,
    "启航之旅": 100000,
    "友谊的小船": 4900,
    "冲浪": 89900,
    "海湾之旅": 799900,
    "鸿运小电视": 1000000,
}

GUARD_PACKAGE_PRICES = {
    3: {3: 534000, 6: 1038000, 12: 2046000},
    2: {3: 4794000, 6: 9588000, 12: 19176000},
    1: {3: 51994000},
}
GUARD_AWARD_PRICE = 198_000
GUARD_AWARD_WINNER_PRICE = 1_900


@dataclass(frozen=True)
class EventDependencies:
    month_str: Callable[[], str]
    profit_to_tenths: Callable[[int, int], int]
    send_cookie_invalid_email: Callable[[str], None]


_dependencies: EventDependencies | None = None


def configure(dependencies: EventDependencies) -> None:
    global _dependencies
    _dependencies = dependencies


def _configured_dependencies() -> EventDependencies:
    if _dependencies is None:
        raise RuntimeError("event ingestion dependencies are not configured")
    return _dependencies


def _timestamp_to_datetime(value: float | str | None) -> datetime.datetime | None:
    """Convert a Bilibili seconds/milliseconds timestamp when it is usable."""
    if value is None:
        return None
    try:
        seconds = int(value)
        if seconds >= 1_000_000_000_000:
            seconds /= 1000
        if seconds >= 946684800:
            return datetime.datetime.fromtimestamp(seconds, SHANGHAI).replace(tzinfo=None)
    except (TypeError, ValueError, OSError, OverflowError):
        return None
    return None


def release_ws_buffer(room_id: int, start: datetime.datetime, now: datetime.datetime,
                      *, broadcast_start: datetime.datetime | None = None) -> bool:
    """Assign this window once. Return whether the caller should flush danmaku."""
    session_id = runtime_state.event_session(room_id)
    window = runtime_state.WS_EVENT_BUFFERS.get(room_id)
    if window is None or session_id is None:
        return False
    if window.events and danmaku_bucket_target(session_id, start) is None:
        return False
    runtime_state.take_ws_buffer(room_id)
    latest = now + FUTURE_TOLERANCE
    confirmed = broadcast_start or start
    if window.tail is not None and window.tail.live_start == confirmed:
        window.tail.released = (session_id, start, latest)
    opening = window.opening
    if opening is not None and (opening.live_start is None or opening.live_start <= confirmed):
        # An HTTPS response for an earlier broadcast cannot admit a newer WS opening.
        opening.released = (session_id, start, latest)
    payments = {}
    attachments = []
    pending = runtime_state.DANMAKU_PENDING.get(room_id)
    has_danmaku = False
    for _, event_time, metrics, uid, segment in window.events:
        if segment.released is None or not start <= event_time <= latest:
            continue
        if isinstance(metrics, int):
            metrics_runtime.observe_concurrency(session_id, event_time, metrics, websocket=True)
            continue
        target = danmaku_bucket_target(session_id, event_time)
        if isinstance(metrics, DanmakuCounts):
            if pending is None:
                runtime_state.DANMAKU_PENDING[room_id] = pending = PendingDanmaku()
            pending.add(event_time, metrics, target, uid)
            has_danmaku = True
        elif isinstance(metrics, Payment):
            attachments.append(replace(metrics, target=target))
        else:
            if target not in payments:
                payments[target] = BucketPayments(event_time)
            group = payments[target]
            group.amounts.update(metrics)
            group.last_event = max(group.last_event, event_time)
            if uid > 0:
                group.uids.add(uid)
    if attachments:
        if payment_writer.writer is None:
            for event in attachments:
                persist_payment(event)
        else:
            payment_writer.writer.submit_later(attachments)
    if payments:
        queue_opening_payments(session_id, payments)
    return has_danmaku


class MyHandler(blivedm.BaseHandler):
    _batch: list[Payment] | None = None

    async def handle_async(self, client, command) -> None:
        room = getattr(client, "tmp_room_id", client.room_id)
        if runtime_state.ROOM_CLIENTS.get(room) is not client or not client.is_authenticated:
            return
        self._batch = []
        try:
            self.handle(client, command)
        except Exception as exc:
            logger.warning("[WS] 事件处理失败 room_id=%s error_type=%s", client.room_id, type(exc).__name__)
        finally:
            events = self._batch
            self._batch = None
        if events and payment_writer.writer is not None:
            await payment_writer.writer.submit(events)

    def _on_red_pocket_v2_new(self, client, message: PopularityRedPocketV2NewMessage) -> None:
        red_pocket_monitor.receive(client, message)
        if message.pocket_type == "guard" and message.guard_num is not None:
            payer = message.uid
            if not payer and isinstance(message.sender_info, dict):
                payer = message.sender_info.get("uid")
            if valid_room_id(payer):
                at = _timestamp_to_datetime(message.start_time)
                if at is not None:
                    attribution.pockets[client.room_id].append((at, str(message.lot_id), payer))

    def _on_red_pocket_winners(self, client, command) -> None:
        data = command.get("data")
        if not isinstance(data, dict) or data.get("rp_type") not in (None, 2):
            return
        lot = upstream_id(data.get("lot_id"))
        winners = data.get("winner_info", data.get("winner_list", ()))
        if lot and isinstance(winners, (list, tuple)):
            identities = (row.get("uid") if isinstance(row, dict) else
                          row[0] if isinstance(row, (list, tuple)) and row else None for row in winners)
            uids = {uid for uid in identities if valid_room_id(uid)}
            if uids:
                received = now_local()
                draw = _timestamp_to_datetime(data.get("timestamp"))
                if draw is None or draw > received + FUTURE_TOLERANCE:
                    draw = received.replace(microsecond=0)
                attribution.winners[client.room_id].append((draw, lot, uids))

    def _on_online_rank_count(self, client, command) -> None:
        data = command.get("data", {})
        room_id = getattr(client, "tmp_room_id", client.room_id)
        if not isinstance(data, dict) or runtime_state.ROOM_CLIENTS.get(room_id) is not client:
            return
        count = data.get("online_count", data.get("count"))
        if type(count) is not int or not 0 <= count <= 2_147_483_647:
            return
        if not client.health_snapshot().get("authenticated"):
            return
        session_id = runtime_state.event_session(room_id)
        if session_id is not None and runtime_state.LAST_STATUS.get(room_id) == 1:
            if metrics_runtime.session_integral(session_id) is not None:
                metrics_runtime.observe_concurrency(session_id, now_local(), count, websocket=True)
            else:
                ws_metric_sampling.pushed(room_id, "concurrency", count)
        elif (window := runtime_state.WS_EVENT_BUFFERS.get(room_id)) is not None:
            window.add(room_id, now_local(), count, 0)

    def _on_realtime_room_metrics(self, client, command) -> None:
        data = command.get("data", {})
        if isinstance(data, dict):
            ws_metric_sampling.pushed(client.room_id, "fans", data.get("fans_club"))

    def _on_live_signal(self, client, command) -> None:
        room = getattr(client, "tmp_room_id", client.room_id)
        if runtime_state.ROOM_CLIENTS.get(room) is not client or not client.health_snapshot().get("authenticated"):
            return
        cmd = command["cmd"].split(":", 1)[0]
        if cmd == "STOP_LIVE_ROOM_LIST":
            data = command.get("data", {})
            rooms = data.get("room_id_list") if isinstance(data, dict) else None
            if not isinstance(rooms, (tuple, list)) or client.room_id not in rooms:
                return
            ws_metric_sampling.pushed(room, "status", 0)
            return
        if str(command.get("roomid", command.get("room_id"))) not in (str(room), str(client.room_id)):
            return
        now = now_local()
        if runtime_state.LOCKED_ROOM_UNTIL.get(room, 0) > now.replace(tzinfo=SHANGHAI).timestamp():
            return
        ws_metric_sampling.pushed(room, "status", int(cmd == "LIVE"))
        segment = runtime_state.STREAM_STARTS.get(room)
        active = segment is not None and runtime_state.LAST_STATUS.get(room) == 1
        window = runtime_state.WS_EVENT_BUFFERS.get(room)
        if cmd == "LIVE":
            start = reported_start(command, now + FUTURE_TOLERANCE)
            key = str(command.get("live_key") or "")
            if start is not None and active and start < segment:
                return
            if active and window is None and (start is None or start == segment):
                return
            if window is None:
                window = runtime_state.await_live_segment(room)
                window.opening = BufferSegment(start, key)
            elif not window.announce_live(start, key):
                return
        else:
            if not active and window is None:
                return
            end = _timestamp_to_datetime(command.get("send_time"))
            if end is None or end > now + FUTURE_TOLERANCE:
                end = now
            end = min(end, now)
            opening = window.opening if window else None
            if (active and end < segment) or (opening and opening.live_start and end < opening.live_start):
                return
            if window is not None and opening is None:
                return
            if active and window is None:
                window = runtime_state.await_live_segment(room)
                window.end_at = end
                previous_start = reported_start(runtime_state.LIVE_INFO.get(room, {}), now) or segment
                window.tail = BufferSegment(previous_start)
            if window is not None:
                # Completed WS-only segments are ineligible even when a later
                # HTTPS-confirmed broadcast reuses the same second or session ID.
                window.opening = None
        runtime_state.WS_SIGNAL_REVISIONS[room] = object()
        if active:
            # Invalidate an in-flight HTTP sample. The next status response
            # settles the integral at the confirmed boundary or replays its tail.
            integral = metrics_runtime.session_integral(runtime_state.event_session(room))
            if integral is not None:
                integral.generation += 1
            runtime_state.SESSION_ATTRIBUTION_PAUSED.add(room)

    _CMD_CALLBACK_DICT: ClassVar[dict] = {
        **blivedm.BaseHandler._CMD_CALLBACK_DICT,
        "POPULARITY_RED_POCKET_WINNER_LIST": _on_red_pocket_winners,
        "POPULARITY_RED_POCKET_V2_WINNER_LIST": _on_red_pocket_winners,
        "ONLINE_RANK_COUNT": _on_online_rank_count,
        "ROOM_REAL_TIME_MESSAGE_UPDATE": _on_realtime_room_metrics,
        "LIVE": _on_live_signal,
        "PREPARING": _on_live_signal,
        "STOP_LIVE_ROOM_LIST": _on_live_signal,
        "ROOM_LOCK": room_lock_events.handle_room_lock,
        "CUT_OFF": room_lock_events.handle_cut_off,
        "WARNING": room_lock_events.handle_warning,
    }

    def _on_interact_word(self, client, message) -> None:
        entry_monitor.receive(client, message)

    def _on_interact_word_v2(self, client, message) -> None:
        entry_monitor.receive(client, message)

    def _event_target(self, room, event_time):
        session_id = runtime_state.event_session(room)
        if session_id is None or room in runtime_state.PENDING_SESSION_ENDS or room in runtime_state.WS_EVENT_BUFFERS:
            return None
        target = danmaku_bucket_target(session_id, event_time)
        return target if target is None or event_time >= target.start_time else None

    def _record_payment(self, client, event_time, uid, category, coins, identities=(),
                        *, captured_owner=None, **fields):
        room = getattr(client, "tmp_room_id", client.room_id)
        if not valid_room_id(room):
            return
        window = runtime_state.WS_EVENT_BUFFERS.get(room)
        original_segment = None
        if captured_owner is None:
            target = self._event_target(room, event_time)
        else:
            original_window, original_segment, target = captured_owner
            if original_segment is None or original_window is not window:
                window = None
            if original_segment is not None and original_segment.released is not None:
                sid, start, end = original_segment.released
                if start <= event_time <= end:
                    target = danmaku_bucket_target(sid, event_time)
        # Day/month receipts keep the canonical WS room ID, including for a configured short ID.
        event = Payment.create(client.room_id, event_time, int(uid or 0), category, int(coins),
                               identities, target=target, **fields)
        if window is not None and target is None:
            window.add(room, event_time, event, event.uid, segment=original_segment)
        if self._batch is not None and payment_writer.writer is not None:
            self._batch.append(event)
        elif payment_writer.writer is not None:
            payment_writer.writer.submit_later([event])
        else:
            persist_payment(event)

    def _record_gift(
        self, client, gift_name, num, total_coin, uname="", uid=0, trigger_cookie_alert=False,
        event_time=None, identities=(), *, blind_count=0, blind_profit=0,
    ) -> None:
        event_time = event_time or now_local()
        self._record_payment(client, event_time, uid, "gift", total_coin, identities,
                             blind_count=blind_count, blind_profit=blind_profit)
        log_message = f"[{client.room_id}] {uname} uid{uid} 赠送 {gift_name}×{num} ({total_coin / 1000:.2f})"
        logger.info(log_message)
        if trigger_cookie_alert and uid == 0:
            _configured_dependencies().send_cookie_invalid_email(log_message)

    def _wait_for_attribution(self, write):
        writer = payment_writer.writer
        if writer is None:
            write()
            return

        async def deferred():
            try:
                await asyncio.wait_for(writer.closing.wait(), timeout=3)
            except TimeoutError:
                pass
            write()

        writer.track(deferred())

    @staticmethod
    def _parse_common_notice_gift(message) -> tuple[str, str]:
        segments = getattr(message, "content_segments", [])
        texts = [segment.text for segment in segments if getattr(segment, "text", "")] if segments else []
        if not texts:
            return "", ""
        return texts[0].strip(), texts[-1].strip()

    def _on_heartbeat(self, client, message) -> None:
        return None

    def _on_danmaku(self, client, message) -> None:
        try:
            room_id = getattr(client, "tmp_room_id", client.room_id)
            if room_id is None:
                return
            if getattr(message, "is_mirror", False):
                return
            window = runtime_state.WS_EVENT_BUFFERS.get(room_id)
            if window is None and (runtime_state.LAST_STATUS.get(room_id, 0) != 1
                                   or room_id in runtime_state.SESSION_ATTRIBUTION_PAUSED):
                return
            event_time = _timestamp_to_datetime(getattr(message, "timestamp", None)) or now_local()
            counts = DanmakuCounts.from_privilege_type(
                int(getattr(message, "privilege_type", 0) or 0),
                dm_type=getattr(message, "dm_type", 0),
            )
            raw_uid = getattr(message, "uid", 0)
            try:
                uid = int(raw_uid)
            except (TypeError, ValueError, OverflowError):
                uid = 0
            if window is not None:
                window.add(room_id, event_time, counts, max(uid, 0))
                return
            session_id = runtime_state.event_session(room_id)
            target = danmaku_bucket_target(session_id, event_time) if session_id is not None else None
            pending = runtime_state.DANMAKU_PENDING.setdefault(room_id, PendingDanmaku())
            pending.add(event_time, counts, target, max(uid, 0))
        except Exception as exc:
            logger.exception("[Danmaku] 统计弹幕时出错: %s", type(exc).__name__, exc_info=False)

    def _on_gift(self, client, message) -> None:
        try:
            if message.coin_type != "gold":
                return
            total_coin = message.total_coin
            value = message.total_price
            is_blind_box = getattr(message, "is_blind_box", None)
            if is_blind_box is None:
                is_blind_box = value != total_coin
            cost = None
            if is_blind_box:
                cost = getattr(message, "blind_cost_coin", None)
                if cost is None and int(total_coin or 0) > 0:
                    cost = int(total_coin)
            # A paid box can have a zero-value award and still incur a cost.
            if value <= 0 and not (value == 0 and cost is not None and cost > 0):
                return
            event_time = _timestamp_to_datetime(getattr(message, "timestamp", None)) or now_local()
            gift_id = int(getattr(message, "gift_id", 0) or 0)
            item = int(getattr(message, "pack_occurrence", 0))
            tid = upstream_id(getattr(message, "tid", ""))
            identities = (f"gift:{tid}:{gift_id}:{item}",) if tid else ()
            count, profit = 0, 0
            if is_blind_box:
                count = int(message.num or 0)
                if cost is not None:
                    profit = _configured_dependencies().profit_to_tenths(value, cost)
                else:
                    logger.warning("[%s] 盲盒成本未知，仅累计数量，不累计盈亏", client.room_id)
            self._record_gift(client, message.gift_name, message.num, value, message.uname,
                              message.uid, True, event_time, identities,
                              blind_count=count, blind_profit=profit)
        except Exception as exc:
            logger.exception("处理礼物记录时出错: %s", type(exc).__name__, exc_info=False)

    def _on_common_notice_danmaku(self, client, message) -> None:
        try:
            sender, gift_name = self._parse_common_notice_gift(message)
            if not gift_name:
                logger.info("[%s] COMMON_NOTICE_DANMAKU 未解析到礼物名: %s", client.room_id, message.content_text)
                return
            coin_value = COMMON_NOTICE_GIFT_COIN_MAP.get(gift_name)
            if coin_value is None:
                logger.info("[%s] COMMON_NOTICE_DANMAKU 未匹配礼物价格: %s", client.room_id, gift_name)
                return
            order_id = upstream_id(getattr(message, "order_id", ""))
            self._record_gift(client, gift_name, 1, coin_value, sender, 0, event_time=now_local(),
                              identities=(f"notice:{order_id}",) if order_id else ())
        except Exception as exc:
            logger.exception("处理 COMMON_NOTICE_DANMAKU 礼物记录时出错: %s", type(exc).__name__, exc_info=False)

    def _on_user_toast_v2(self, client, message) -> None:
        try:
            raw_price = int(message.price)
            num = int(message.num)
            if raw_price <= 0 or num <= 0:
                return
            red = raw_price == GUARD_AWARD_WINNER_PRICE
            unit = getattr(message, "unit", "月")
            level = int(message.guard_level)
            if red:
                total_coins = GUARD_AWARD_PRICE
            elif unit == "月" and num in (3, 6, 12):
                standard = GUARD_PACKAGE_PRICES.get(level, {}).get(num)
                total_coins = standard if standard is not None and 2 * raw_price > standard else raw_price
            else:
                total_coins = raw_price if unit != "月" else raw_price * num
            event_time = _timestamp_to_datetime(getattr(message, "start_time", None)) or now_local()
            identity = upstream_id(getattr(message, "payflow_id", ""))
            winner = int(message.uid or 0)
            room = getattr(client, "tmp_room_id", client.room_id)
            window = runtime_state.WS_EVENT_BUFFERS.get(room)
            owner = (window, window.current if window else None, self._event_target(room, event_time))

            def write():
                award = ""
                shares = ()
                if red:
                    purchaser, award = attribution.red_guard(
                        client.room_id, winner, upstream_id(getattr(message, "lot_id", 0)), event_time,
                    )
                    shares = ((winner, GUARD_AWARD_WINNER_PRICE),
                              (purchaser, GUARD_AWARD_PRICE - GUARD_AWARD_WINNER_PRICE))
                identities = tuple(key for key in (f"guard:{identity}" if identity else "", award) if key)
                self._record_payment(client, event_time, winner, "guard", total_coins, identities,
                                     captured_owner=owner, whale_shares=shares)

            if red:
                self._wait_for_attribution(write)
            else:
                write()
            logger.info("[%s] %s 上舰 lvl=%s num=%s 修正后=%.3f RMB", client.room_id,
                        message.username, level, num, total_coins / 1000)
        except Exception as exc:
            logger.exception("处理舰长记录时出错: %s", type(exc).__name__, exc_info=False)

    def _on_super_chat(self, client, message) -> None:
        try:
            room_id = client.room_id
            if room_id is None:
                return
            value = money("super_chat", message.price)
            event_time = _timestamp_to_datetime(getattr(message, "start_time", None))
            if event_time is None:
                event_time = _timestamp_to_datetime(getattr(message, "timestamp", None))
            if event_time is None:
                event_time = _timestamp_to_datetime(getattr(message, "ts", None))
            event_time = event_time or now_local()
            user_info = getattr(message, "user_info", None)
            uname = getattr(message, "uname", "") or (user_info.get("uname", "") if isinstance(user_info, dict) else "")
            uid = getattr(message, "uid", 0) or (user_info.get("uid", 0) if isinstance(user_info, dict) else 0)
            message_id = upstream_id(getattr(message, "id", 0))
            if value <= 0:
                return
            self._record_payment(client, event_time, uid, "super_chat", int(value.scaleb(3)),
                                 (f"sc:{message_id}",) if message_id else (),
                                 steel=value < 30, sc_log=(uname, getattr(message, "message", "") or ""))
            logger.info("[%s] SC ¥%.2f %s %s: %s", room_id, value, uname, uid, getattr(message, "message", "") or "")
        except Exception as exc:
            logger.exception("处理醒目留言记录时出错: %s", type(exc).__name__, exc_info=False)
