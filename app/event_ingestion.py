"""Bilibili websocket event ingestion backed by canonical runtime state."""

import asyncio
import datetime
import json
import logging
import threading
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import ClassVar

from sqlalchemy.exc import SQLAlchemyError

from . import (
    DanmakuCounts,
    PendingDanmaku,
    blivedm,
    config,
    room_lock_events,
    runtime_state,
)
from .metrics_runtime import (
    current_bucket_index,
    danmaku_bucket_target,
    queue_opening_payments,
    record_payment,
    restore_session,
)
from .blivedm.models.web import PopularityRedPocketV2NewMessage
from .models import (
    LiveSession,
    RoomBlindBoxMonthly,
    RoomLiveStats,
    RoomStatsMonthly,
    SuperChatLog,
)
from .redis_metrics import register_payer
from .repositories.entries import save_entries
from .runtime_state import SHANGHAI
from .whale_metrics import record_whale_revenue
from .ws_event_buffer import FUTURE_TOLERANCE, BucketPayments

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


def release_ws_buffer(room_id: int, start: datetime.datetime, now: datetime.datetime) -> bool:
    """Assign this window once. Return whether the caller should flush danmaku."""
    session_id = runtime_state.event_session(room_id)
    if session_id is None or danmaku_bucket_target(session_id, start) is None:
        return False
    window = runtime_state.take_ws_buffer(room_id)
    if window is None:
        return False
    latest = now + FUTURE_TOLERANCE
    payments = {}
    pending = runtime_state.DANMAKU_PENDING.get(room_id)
    has_danmaku = False
    for _, event_time, metrics, uid in window.events:
        if not start <= event_time <= latest:
            continue
        target = danmaku_bucket_target(session_id, event_time)
        if isinstance(metrics, DanmakuCounts):
            if pending is None:
                runtime_state.DANMAKU_PENDING[room_id] = pending = PendingDanmaku()
            pending.add(event_time, metrics, target, uid)
            has_danmaku = True
        else:
            if target not in payments:
                payments[target] = BucketPayments(event_time)
            group = payments[target]
            group.amounts.update(metrics)
            group.last_event = max(group.last_event, event_time)
            if uid > 0:
                group.uids.add(uid)
    if payments:
        queue_opening_payments(session_id, payments)
    return has_danmaku


class MyHandler(blivedm.BaseHandler):
    def _on_red_pocket_v2_new(self, client, message: PopularityRedPocketV2NewMessage) -> None:
        red_pocket_monitor.receive(client, message)

    _CMD_CALLBACK_DICT: ClassVar[dict] = {
        **blivedm.BaseHandler._CMD_CALLBACK_DICT,
        "ROOM_LOCK": room_lock_events.handle_room_lock,
        "CUT_OFF": room_lock_events.handle_cut_off,
        "WARNING": room_lock_events.handle_warning,
    }

    def _on_interact_word(self, client, message) -> None:
        entry_monitor.receive(client, message)

    def _on_interact_word_v2(self, client, message) -> None:
        entry_monitor.receive(client, message)

    def _resolve_session(self, client, session_id: int | None, event_time: datetime.datetime) -> int | None:
        if client.room_id in runtime_state.SESSION_ATTRIBUTION_PAUSED:
            return None
        if session_id is not None:
            return session_id
        room_id = client.room_id
        if room_id is None:
            return None
        open_session = LiveSession.find_open_session(room_id)
        if open_session is None:
            return None
        resolved_id, start_time = open_session
        restore_session(resolved_id, room_id, start_time or event_time)
        runtime_state.CURRENT_SESSIONS[room_id] = resolved_id
        return resolved_id

    def _record_payment_metrics(
        self,
        client,
        session_id: int | None,
        uid: int,
        event_time: datetime.datetime,
        gift: float = 0.0,
        guard: float = 0.0,
        super_chat: float = 0.0,
        steel_coin: bool = False,
    ) -> bool:
        registration = None
        if int(uid or 0) > 0:
            registration = register_payer(
                client.room_id,
                session_id,
                current_bucket_index(session_id, event_time),
                int(uid),
                event_time.date(),
                event_time.strftime("%Y%m"),
                steel_coin=steel_coin,
            )
        if registration is not None and registration.session is not None and registration.session.size is not None:
            LiveSession.set_payer_count(session_id, registration.session.size)
        if registration is not None and registration.monthly.size is not None:
            RoomStatsMonthly.set_payer_count(
                client.room_id,
                event_time.strftime("%Y%m"),
                registration.monthly.size,
            )
        steel_delta = int(
            registration is not None
            and registration.steel_coin is not None
            and registration.steel_coin.added
        )
        RoomLiveStats.add_metrics(
            client.room_id,
            event_time.date(),
            gift=gift,
            guard=guard,
            super_chat=super_chat,
            payer_count=registration.daily.size if registration is not None else None,
            steel_coin_delta=steel_delta,
        )
        return bool(registration is not None and registration.bucket is not None and registration.bucket.added)

    def _record_payment(self, client, event_time, uid, category, value, coins, event_key, *, steel_coin=False):
        room_id = client.room_id
        amounts = {category: value}
        window = runtime_state.WS_EVENT_BUFFERS.get(room_id)
        if window is not None:
            window.add(room_id, event_time, amounts, int(uid or 0))
        month = event_time.strftime("%Y%m")
        record_whale_revenue(room_id, month, int(uid or 0), coins, event_key, category)
        RoomStatsMonthly.add_amounts(room_id, month, **amounts)
        if window is not None:
            self._record_payment_metrics(client, None, uid, event_time, steel_coin=steel_coin, **amounts)
            return amounts

        session_id = runtime_state.event_session(room_id)
        if session_id:
            LiveSession.add_values_by_id(session_id, **amounts)
        elif room_id not in runtime_state.SESSION_ATTRIBUTION_PAUSED:
            LiveSession.add_values_by_room_open(room_id, **amounts)
        session_id = self._resolve_session(client, session_id, event_time)
        added = self._record_payment_metrics(client, session_id, uid, event_time, steel_coin=steel_coin, **amounts)
        active = runtime_state.event_session(room_id)
        if active:
            record_payment(active, event_time, payer_added=added, **amounts)
        return None

    def _record_blind_box(
        self,
        client,
        num: int,
        total_price: int,
        total_coin: int | None,
        event_time: datetime.datetime,
        buffered: dict | None = None,
    ) -> None:
        if num <= 0:
            return
        dependencies = _configured_dependencies()
        if total_coin is None:
            logger.warning("[%s] 盲盒成本未知，仅累计数量，不累计盈亏", client.room_id)
            profit = 0
        else:
            profit = dependencies.profit_to_tenths(total_price, total_coin)
        RoomBlindBoxMonthly.add_amounts(client.room_id, event_time.strftime("%Y%m"), count=num, profit=profit)
        if buffered is not None:
            # Share one window slot with the gift that contained this blind box.
            buffered.update(blind_box_count=num, blind_box_profit=profit)
            return
        session_id = runtime_state.event_session(client.room_id)
        if session_id:
            LiveSession.add_values_by_id(session_id, blind_box_count=num, blind_box_profit=profit)
        elif client.room_id not in runtime_state.SESSION_ATTRIBUTION_PAUSED:
            LiveSession.add_values_by_room_open(client.room_id, blind_box_count=num, blind_box_profit=profit)
        active_session_id = runtime_state.event_session(client.room_id)
        if active_session_id:
            record_payment(
                active_session_id,
                event_time,
                blind_box_count=num,
                blind_box_profit=profit,
            )

    def _record_gift(
        self,
        client,
        gift_name: str,
        num: int,
        total_coin: int,
        uname: str = "",
        uid: int = 0,
        trigger_cookie_alert: bool = False,
        event_time: datetime.datetime | None = None,
        event_key: str | None = None,
    ) -> dict | None:
        dependencies = _configured_dependencies()
        value = total_coin / 1000
        event_time = event_time or now_local()
        resolved_event_key = event_key or (
            f"gift:{client.room_id}:{uid}:{int(event_time.replace(tzinfo=SHANGHAI).timestamp())}:"
            f"{gift_name}:{num}:{total_coin}"
        )
        buffered = self._record_payment(client, event_time, uid, "gift", value, int(total_coin), resolved_event_key)
        log_message = f"[{client.room_id}] {uname} uid{uid} 赠送 {gift_name}×{num} ({value:.2f})"
        logger.info(log_message)
        if trigger_cookie_alert and uid == 0:
            dependencies.send_cookie_invalid_email(log_message)
        return buffered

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
            room_id = client.room_id
            if room_id is None:
                return
            if getattr(message, "is_mirror", False):
                return
            window = runtime_state.WS_EVENT_BUFFERS.get(room_id)
            if window is None and runtime_state.LAST_STATUS.get(room_id, 0) != 1:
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
            if target is None:
                session_id = self._resolve_session(client, None, event_time)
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
            buffered = self._record_gift(
                client,
                message.gift_name,
                message.num,
                value,
                message.uname,
                message.uid,
                True,
                event_time,
                event_key=(
                    f"gift:{getattr(message, 'tid', '') or getattr(message, 'rnd', '')}"
                    if getattr(message, "tid", "") or getattr(message, "rnd", "")
                    else None
                ),
            )
            if is_blind_box:
                self._record_blind_box(
                    client,
                    int(message.num or 0),
                    int(value),
                    cost,
                    event_time,
                    buffered,
                )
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
            event_time = now_local()
            self._record_gift(
                client,
                gift_name,
                1,
                coin_value,
                sender,
                event_time=event_time,
                event_key=f"common_notice:{client.room_id}:{sender}:{gift_name}:{int(event_time.replace(tzinfo=SHANGHAI).timestamp())}",
            )
        except Exception as exc:
            logger.exception("处理 COMMON_NOTICE_DANMAKU 礼物记录时出错: %s", type(exc).__name__, exc_info=False)

    def _record_guard(
        self,
        client,
        username: str,
        uid: int,
        guard_level: int,
        num: int,
        raw_price: int,
        start_time: float | str | None,
        event_key: str | None = None,
        *,
        unit: str,
    ) -> None:
        room_id = client.room_id
        if room_id is None:
            return
        raw_price, num = int(raw_price), int(num)
        is_red_pack = raw_price == 1900
        if is_red_pack:
            total_coins = 198000
        elif unit == "月" and num in (3, 6, 12):
            standard_price = GUARD_PACKAGE_PRICES.get(int(guard_level), {}).get(num)
            total_coins = (
                standard_price
                if standard_price is not None and 2 * raw_price > standard_price
                else raw_price
            )
        else:
            total_coins = raw_price * num
        value = total_coins / 1000
        event_time = _timestamp_to_datetime(start_time) or now_local()
        resolved_event_key = event_key or (
            f"guard:{room_id}:{uid}:{int(event_time.replace(tzinfo=SHANGHAI).timestamp())}:"
            f"{guard_level}:{num}:{raw_price}"
        )
        self._record_payment(client, event_time, uid, "guard", value, total_coins, resolved_event_key)
        logger.info(
            "[%s] %s %s 上舰 lvl=%s num=%s 修正后=%.1f RMB %s",
            room_id,
            username,
            uid,
            guard_level,
            num,
            value,
            "(红包上舰)" if is_red_pack else "",
        )

    def _on_user_toast_v2(self, client, message) -> None:
        try:
            self._record_guard(
                client,
                getattr(message, "username", ""),
                getattr(message, "uid", 0),
                getattr(message, "guard_level", 0),
                getattr(message, "num", 0),
                getattr(message, "price", 0),
                getattr(message, "start_time", None),
                event_key=(
                    f"guard:{client.room_id}:{getattr(message, 'uid', 0)}:"
                    f"{getattr(message, 'start_time', 0)}:{getattr(message, 'guard_level', 0)}:"
                    f"{getattr(message, 'num', 0)}:{getattr(message, 'price', 0)}"
                ),
                unit=getattr(message, "unit", ""),
            )
        except Exception as exc:
            logger.exception("处理舰长记录时出错: %s", type(exc).__name__, exc_info=False)

    def _on_super_chat(self, client, message) -> None:
        try:
            room_id = client.room_id
            if room_id is None:
                return
            value = message.price
            event_time = _timestamp_to_datetime(getattr(message, "start_time", None))
            if event_time is None:
                event_time = _timestamp_to_datetime(getattr(message, "timestamp", None))
            if event_time is None:
                event_time = _timestamp_to_datetime(getattr(message, "ts", None))
            event_time = event_time or now_local()
            user_info = getattr(message, "user_info", None)
            uname = getattr(message, "uname", "") or (user_info.get("uname", "") if isinstance(user_info, dict) else "")
            uid = getattr(message, "uid", 0) or (user_info.get("uid", 0) if isinstance(user_info, dict) else 0)
            message_id = getattr(message, "id", 0)
            event_key = (
                f"sc:{room_id}:{message_id}"
                if message_id
                else f"sc:{room_id}:{uid}:{int(event_time.replace(tzinfo=SHANGHAI).timestamp())}:{value}:{getattr(message, 'message', '')}"
            )
            self._record_payment(
                client, event_time, uid, "super_chat", value, int(value) * 1000, event_key, steel_coin=value < 30,
            )
            SuperChatLog.log_sc(room_id, uname, uid, value, getattr(message, "message", "") or "", event_time)
            logger.info("[%s] SC ¥%.2f %s %s: %s", room_id, value, uname, uid, getattr(message, "message", "") or "")
        except Exception as exc:
            logger.exception("处理醒目留言记录时出错: %s", type(exc).__name__, exc_info=False)
