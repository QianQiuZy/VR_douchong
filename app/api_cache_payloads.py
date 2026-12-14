"""Bulk snapshot presentation, using the same scalar helpers as legacy reports."""

from __future__ import annotations

import hashlib
import pickle
from collections import defaultdict
from collections.abc import Iterable
from decimal import Decimal
from functools import cache
from itertools import groupby
from types import SimpleNamespace
from typing import TYPE_CHECKING

from . import danmaku_metrics, room_config, runtime_state
from .metrics_runtime import active_concurrency, live_concurrency_fields
from .api_cache_http import (
    GIFT_LIGHT_CACHE_PATH,
    GIFT_PATH,
    LIVE_SESSIONS_PATH,
    LIVE_SESSIONS_WITH_STATS_CACHE_PATH,
)
from .api_cache_store import encode
from .repositories.tables import BucketRow, month_str
from .whale_metrics import whale_dependency_payload


if TYPE_CHECKING:
    from .api_cache_source import Snapshot


def daily_aggregates(rows: list[dict]) -> dict[int, tuple[int, int, int]]:
    result = {}
    for row in rows:
        rid = int(row["room_id"])
        duration, days, steel = result.get(rid, (0, 0, 0))
        seconds = int(row.get("duration") or 0)
        result[rid] = (
            duration + seconds + int(row.get("invalid_live_seconds") or 0),
            days + int(seconds >= 7200),
            steel + int(row.get("steel_coin_count") or 0),
        )
    return result


def summaries(
    month: str,
    base: dict[str, list[dict]],
    aggregates: dict,
    session_rooms: set[int],
    *,
    empty: bool = False,
    lookup=active_concurrency,
) -> list[dict]:
    from . import api_app

    current = month == month_str() and not empty
    info = {int(row["room_id"]): row for row in base["room_info"]}
    monthly = {
        int(row["room_id"]): row
        for row in base["room_stats_monthly"]
        if row["month"] == month and not empty
    }
    blind = {
        int(row["room_id"]): row
        for row in base["room_blind_box_monthly"]
        if row["month"] == month and not empty
    }
    rooms = (
        set(room_config.get_room_ids()) | set(monthly) | set(aggregates) | session_rooms
    )
    out = []
    for rid in sorted(rooms):
        row = monthly.get(rid, {})
        metrics_row = SimpleNamespace(**row) if row else None
        bb = blind.get(rid, {})
        room = info.get(rid, {})
        duration, days, steel = aggregates.get(rid, (0, 0, 0))
        live = runtime_state.LIVE_INFO.get(rid, {}).copy() if current else {}
        guards = (
            (runtime_state.GUARD_COUNTS.get(rid, {}) or {}).copy() if current else {}
        )
        status = runtime_state.LAST_STATUS.get(rid, 0) if current else 0
        concurrency = None
        if current and status == 1:
            sample = lookup(rid, runtime_state.CURRENT_SESSIONS.get(rid))
            concurrency = sample[2] if sample else None
        value = {
            "room_id": rid,
            "anchor_name": room.get("anchor_name")
            or room_config.get_room_anchor_name(rid),
            "attention": room.get("attention") or 0,
            "status": status,
            "gift": row.get("gift") or 0.0,
            "guard": row.get("guard") or 0.0,
            "super_chat": row.get("super_chat") or 0.0,
            "payer_count": row.get("payer_count") or 0,
            "steel_coin_count": steel,
            "blind_box_count": bb.get("blind_box_count") or 0,
            "blind_box_profit": api_app._profit_display(bb.get("blind_box_profit")),
            "live_duration": api_app._seconds_to_hms(duration),
            "effective_days": days,
            "live_time": live.get("live_time", "0000-00-00 00:00:00"),
            "title": live.get("title", ""),
            "month": month,
            **{
                name: guards.get(name, 0) if current else None
                for name in ("guard_1", "guard_2", "guard_3")
            },
            "fans_count": runtime_state.FANS_COUNT.get(rid, 0) if current else None,
            "danmaku": danmaku_metrics.monthly_report(
                metrics_row, rid, month, current=current, empty=empty
            ),
            "whale_dependency": (
                whale_dependency_payload(None, "unavailable")
                if empty
                else api_app._whale_dependency_for_room(metrics_row, rid, month)
            ),
        }
        if current:
            value["current_concurrency"] = concurrency
        out.append(value)
    return out


def year_summaries(year: str, base: dict, inputs: dict, *, empty: bool = False) -> list[dict]:
    """Roll up the existing monthly totals and cached daily aggregates, without SQL."""
    from . import api_app

    current_month = month_str()
    current = year == current_month[:4] and not empty
    cutoff = current_month if current else year + "12"

    def selected(month):
        return not empty and month[:4] == year and month <= cutoff

    info = {int(row["room_id"]): row for row in base["room_info"]}
    monthly = defaultdict(dict)
    blind = defaultdict(list)
    aggregates = defaultdict(lambda: [0, 0])
    rooms = set(room_config.get_room_ids())
    for row in base["room_stats_monthly"]:
        if selected(row["month"]):
            rid = int(row["room_id"])
            monthly[rid][row["month"]] = row
            rooms.add(rid)
    for row in base["room_blind_box_monthly"]:
        if selected(row["month"]):
            rid = int(row["room_id"])
            blind[rid].append(row)
            rooms.add(rid)
    for month, (daily, session_rooms) in inputs.items():
        if not selected(month):
            continue
        for rid, (seconds, days, _steel) in daily.items():
            aggregates[rid][0] += seconds
            aggregates[rid][1] += days
        rooms.update(daily, session_rooms)
    out = []
    for rid in sorted(rooms):
        rows = list(monthly[rid].values())
        room = info.get(rid, {})
        live = runtime_state.LIVE_INFO.get(rid, {}).copy() if current else {}
        guards = (runtime_state.GUARD_COUNTS.get(rid, {}) or {}).copy() if current else {}
        seconds, days = aggregates[rid]
        out.append({
            "room_id": rid,
            "anchor_name": room.get("anchor_name") or room_config.get_room_anchor_name(rid),
            "attention": room.get("attention") or 0,
            "status": runtime_state.LAST_STATUS.get(rid, 0) if current else 0,
            **{
                field: float(sum(Decimal(str(row.get(field) or 0)) for row in rows))
                for field in ("gift", "guard", "super_chat")
            },
            "payer_count": None,
            "steel_coin_count": None,
            "blind_box_count": sum(int(row.get("blind_box_count") or 0) for row in blind[rid]),
            "blind_box_profit": float(sum(
                Decimal(str(api_app._profit_display(row.get("blind_box_profit"))))
                for row in blind[rid]
            )),
            "live_duration": api_app._seconds_to_hms(seconds),
            "effective_days": days,
            "live_time": live.get("live_time", "0000-00-00 00:00:00"),
            "title": live.get("title", ""),
            "year": year,
            **{
                field: guards.get(field, 0) if current else None
                for field in ("guard_1", "guard_2", "guard_3")
            },
            "fans_count": runtime_state.FANS_COUNT.get(rid, 0) if current else None,
        })
    return out


def _sc_payload(rid, month, sc):
    from . import api_app

    logs = [
        {
            key: api_app._format_optional_timestamp(row[key])
            if key == "send_time"
            else row[key]
            for key in ("send_time", "uname", "uid", "price", "message")
        }
        for row in sc
    ]
    return {"room_id": rid, "month": month, "list": logs}


def _session_payloads(rid, month, rows, buckets, lookup):
    from . import api_app

    sessions = []
    sessions_with_stats = []
    for row in sorted(
        rows,
        key=lambda row: (row["start_time"], row["id"]),
    ):
        value = {
            key: row.get(key)
            for key in (
                "title",
                "gift",
                "guard",
                "super_chat",
                "blind_box_count",
                "start_guard_1",
                "start_guard_2",
                "start_guard_3",
                "start_fans_count",
                "start_attention",
                "end_guard_1",
                "end_guard_2",
                "end_guard_3",
                "end_fans_count",
                "end_attention",
                "avg_concurrency",
                "max_concurrency",
            )
        }
        value.update(
            start_time=api_app._format_optional_timestamp(row["start_time"]),
            end_time=api_app._format_optional_timestamp(row["end_time"]),
            payer_count=row.get("payer_count") or 0,
            danmaku=danmaku_metrics.session_report(SimpleNamespace(**row)),
            blind_box_profit=api_app._profit_display(
                row.get("blind_box_profit")
            ),
            **live_concurrency_fields(rid, row["id"], row["end_time"], value["avg_concurrency"],
                                      value["max_concurrency"], lookup=lookup),
        )
        sessions.append(value)
        sessions_with_stats.append({
            **value,
            "stats_15m": [
                api_app._format_15m_stats(bucket[2:])
                for bucket in sorted(
                    buckets.get(int(row["id"]), []),
                    key=lambda b: b.bucket_index,
                )
            ],
        })
    return {
        path: {"room_id": rid, "month": month, "sessions": items}
        for path, items in (
            (LIVE_SESSIONS_PATH, sessions),
            (LIVE_SESSIONS_WITH_STATS_CACHE_PATH, sessions_with_stats),
        )
    }


def _history_session_bodies(rid, month, sessions, rows, lookup):
    # Keep the bucket index and both uncompressed variants local to one room.
    by_session = defaultdict(list)
    for bucket in rows:
        by_session[bucket.session_id].append(bucket)
    payloads = _session_payloads(rid, month, sessions, by_session, lookup)
    return {path: encode(payload) for path, payload in payloads.items()}


def prepare_history_details(
    month: str, sessions: list[dict], buckets: Iterable[BucketRow], super_chats: Iterable[dict]
) -> dict[int, dict[str, bytes]]:
    """Consume each ordered server-side cursor fully before opening the next one."""
    details = {}
    by_room = defaultdict(list)
    for row in sessions:
        by_room[int(row["room_id"])].append(row)
    lookup = cache(active_concurrency)
    for rid, rows in groupby(buckets, key=lambda row: row.room_id):
        details[rid] = _history_session_bodies(rid, month, by_room[rid], rows, lookup)
    for rid, rows in groupby(super_chats, key=lambda row: int(row["room_id"])):
        details.setdefault(rid, {})["/gift/sc"] = encode(_sc_payload(rid, month, rows))
    return details


class PayloadBuilder:
    def __init__(self):
        self.previous_sc: dict[int, list[dict]] = {}
        self.sc_bodies: dict[int, bytes] = {}
        self.current_month: str | None = None
        self.payload_bodies: dict[str, tuple[bytes, bytes]] = {}
        self.summary_inputs: dict[str, tuple[dict, set[int]]] = {}

    def year_values(self, year: str, base: dict) -> dict[str, bytes]:
        return {
            "/gift/by_month": encode(year_summaries(year, base, self.summary_inputs)),
            "_empty:/gift/by_month": encode(year_summaries(year, base, {}, empty=True)),
        }

    def summary_values(
        self, month: str, base: dict, aggregates: dict, rooms: set[int], *, lookup=active_concurrency
    ) -> dict[str, bytes]:
        rows = summaries(month, base, aggregates, rooms, lookup=lookup)
        values = {
            "/gift/by_month": encode(
                [
                    {k: v for k, v in row.items() if k != "current_concurrency"}
                    for row in rows
                ]
            )
        }
        if month == month_str():
            values[GIFT_PATH] = encode(rows)
            omitted = {"danmaku", "whale_dependency"}
            values[GIFT_LIGHT_CACHE_PATH] = encode(
                [{key: value for key, value in row.items() if key not in omitted} for row in rows]
            )
        return values

    def body(self, field: str, payload: dict, current: bool) -> bytes:
        if not current:
            return encode(payload)
        # Hash the typed values (including Decimal) without retaining their nested rows.
        digest = hashlib.sha256(pickle.dumps(payload, protocol=5)).digest()
        cached = self.payload_bodies.get(field)
        if cached is not None and cached[0] == digest:
            return cached[1]
        body = encode(payload)
        self.payload_bodies[field] = (digest, body)
        return body

    def build(self, snapshot: Snapshot) -> dict[str, bytes]:
        from . import api_app

        month = snapshot.month
        current = month == month_str()
        aggregates = daily_aggregates(snapshot.tables["room_live_stats"])
        session_rooms = {int(row["room_id"]) for row in snapshot.tables["live_session"]}
        # All response variants in this generation share each room's sampled tail.
        lookup = cache(active_concurrency)
        values = self.summary_values(month, snapshot.base, aggregates, session_rooms, lookup=lookup)
        entries = api_app._serialize_entry_rows(snapshot.tables.get("room_entry_log", []))
        by_room = defaultdict(list)
        by_uid = defaultdict(list)
        for entry in entries:
            by_room[entry["room_id"]].append(entry)
            by_uid[entry["uid"]].append(entry)
        values[api_app.ENTRY_PATH] = encode({"items": entries})
        values[f"_empty:{api_app.ENTRY_PATH}"] = encode({"items": []})
        for mode, index in (("room", by_room), ("uid", by_uid)):
            for ident, items in index.items():
                field = f"{api_app.ENTRY_PATH}:{mode}:{ident}"
                values[field] = encode({"items": items})
                values[f"_entry-member:{field}"] = b"1"
        values["_entry-index"] = b"2"
        if current:
            values[api_app.RECENT_PATH] = encode(
                {"items": api_app._serialize_entry_rows(snapshot.recent_entries)}
            )
        self.summary_inputs[month] = (aggregates, session_rooms)
        if current and self.current_month != month:
            self.previous_sc.clear()
            self.sc_bodies.clear()
            self.payload_bodies.clear()
            self.current_month = month
        groups: dict[str, dict[int, list[dict]]] = {}
        rooms = set(room_config.get_room_ids()) | snapshot.details.keys()
        for table, rows in snapshot.tables.items():
            if table in {"room_entry_log", "live_session_15m_stats"}:
                continue  # Entries have their own domain. Buckets need only the session index.
            grouped = defaultdict(list)
            for row in rows:
                grouped[int(row["room_id"])].append(row)
            groups[table] = grouped
            rooms.update(grouped)
        for rows in snapshot.base.values():
            rooms.update(int(row["room_id"]) for row in rows)
        buckets: dict[int, list[BucketRow]] = defaultdict(list)
        for bucket in snapshot.tables.get("live_session_15m_stats", []):
            rooms.add(bucket.room_id)
            buckets[bucket.session_id].append(bucket)
        if current:
            for rid in self.previous_sc.keys() - rooms:
                del self.previous_sc[rid], self.sc_bodies[rid]
        for rid in sorted(rooms):
            values[f"_room:{rid}"] = b"1"
            daily_metrics = {
                str(row["date"]): row for row in groups["room_live_stats"].get(rid, [])
            }
            attention = {
                str(row["date"]): row for row in groups["attention"].get(rid, [])
            }
            daily = []
            for date in sorted(daily_metrics.keys() | attention.keys()):
                row = attention.get(date, {})
                metrics = daily_metrics.get(date, {})
                daily.append(
                    {
                        "date": date.replace("-", ""),
                        "attention": str(int(row.get("attention") or 0)),
                        **{
                            key: None if row.get(key) in (None, "") else int(row[key])
                            for key in ("guard_1", "guard_2", "guard_3", "fans_count")
                        },
                        **{
                            key: float(metrics.get(key) or 0)
                            for key in ("gift", "guard", "super_chat")
                        },
                        **{
                            key: int(metrics.get(key) or 0)
                            for key in ("payer_count", "steel_coin_count")
                        },
                    }
                )
            values[f"/gift/attention:{rid}"] = self.body(
                f"/gift/attention:{rid}",
                {"room_id": rid, "month": month, "attention": daily},
                current,
            )
            prepared = snapshot.details.get(rid, {})
            if "/gift/sc" in prepared:
                body = prepared["/gift/sc"]
            else:
                sc = sorted(
                    groups.get("super_chat_log", {}).get(rid, []),
                    key=lambda row: (row["send_time"], row["id"]),
                )
                if current and self.previous_sc.get(rid) == sc:
                    body = self.sc_bodies[rid]
                else:
                    body = encode(_sc_payload(rid, month, sc))
                if current:
                    # Always follow the reader's latest rows, even when equal
                    # values allow us to reuse the previous compressed body.
                    self.previous_sc[rid] = sc
                    self.sc_bodies[rid] = body
            values[f"/gift/sc:{rid}"] = body
            if LIVE_SESSIONS_PATH in prepared:
                for path in (LIVE_SESSIONS_PATH, LIVE_SESSIONS_WITH_STATS_CACHE_PATH):
                    values[f"{path}:{rid}"] = prepared[path]
            else:
                for path, payload in _session_payloads(
                    rid, month, groups["live_session"].get(rid, []), buckets, lookup
                ).items():
                    field = f"{path}:{rid}"
                    values[field] = self.body(field, payload, current)
        values["_empty:/gift/by_month"] = encode(
            summaries(month, snapshot.base, {}, set(), empty=True)
        )
        for path, name in (
            (LIVE_SESSIONS_PATH, "sessions"),
            (LIVE_SESSIONS_WITH_STATS_CACHE_PATH, "sessions"),
            ("/gift/attention", "attention"),
            ("/gift/sc", "list"),
        ):
            values[f"_empty:{path}"] = encode({"room_id": 0, "month": month, name: []})
        return values
