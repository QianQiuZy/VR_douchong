"""Room status polling with independently paced UID and room detail fallbacks."""

import asyncio
from collections.abc import AsyncIterator, Callable, Iterable
from itertools import islice
from typing import TypeGuard

from . import bilibili_gateway, room_config, runtime_state, ws_metric_sampling

BATCH_SIZE = 100


def valid_room_status(info: object, room_id: int) -> TypeGuard[dict]:
    if not isinstance(info, dict) or str(info.get("live_status")) not in {"0", "1", "2"}:
        return False
    if str(room_id) not in (str(info.get("room_id")), str(info.get("short_id"))):
        return False
    try:
        uid = int(str(info.get("uid")))
    except ValueError:
        return False
    return uid > 0 and runtime_state.ROOM_UIDS.get(room_id, uid) == uid


class _FallbackRooms:
    def __init__(self):
        self.active: dict[int, object] = {}
        self.ready = asyncio.Event()

    def add(self, rooms: Iterable[int]) -> None:
        for room in rooms:
            self.active.setdefault(room, object())
        if self.active:
            self.ready.set()

    def discard(self, rooms: Iterable[int]) -> None:
        for room in rooms:
            self.active.pop(room, None)

    async def wait(self) -> None:
        while not self.active:
            self.ready.clear()
            await self.ready.wait()

    async def batches(self, size: int) -> AsyncIterator[dict[int, object]]:
        served = set()
        while True:
            await self.wait()
            served.intersection_update(self.active.values())
            batch = dict(islice(((r, token) for r, token in self.active.items() if token not in served), size))
            if not batch:
                served.clear()
                continue
            served.update(batch.values())
            yield batch


class LiveStatusPoller:
    def __init__(self, observe: Callable[[int, dict | None, bool], None]):
        self.observe = observe
        self.uid_fallback = _FallbackRooms()
        self.detail = _FallbackRooms()
        self.missing_uids = asyncio.Event()

    async def run(self) -> None:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self.resolve_uids())
            tasks.create_task(self.poll_uids())
            tasks.create_task(self.poll_details())
            await self.poll_primary()

    async def resolve_uids(self) -> None:
        while True:
            await self.missing_uids.wait()
            self.missing_uids.clear()
            missing = [room for room in room_config.get_room_ids() if room not in runtime_state.ROOM_UIDS]
            for room in missing:
                if room in runtime_state.ROOM_UIDS or room not in room_config.get_room_ids():
                    continue
                client = runtime_state.ROOM_CLIENTS.get(room)
                uid = getattr(client, "room_owner_uid", None)
                if not isinstance(uid, int) or uid <= 0:
                    uid = await bilibili_gateway.lookup_room_uid(room)
                if uid and room not in runtime_state.ROOM_UIDS and room in room_config.get_room_ids():
                    bilibili_gateway.remember_room_uid(room, uid)
                await asyncio.sleep(1)
            if any(room not in runtime_state.ROOM_UIDS for room in missing if room in room_config.get_room_ids()):
                await asyncio.sleep(30)

    async def poll_primary(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            rooms = room_config.get_room_ids()
            removed = self.uid_fallback.active.keys() - rooms
            self.uid_fallback.discard(removed)
            self.detail.discard(removed)
            if any(room not in runtime_state.ROOM_UIDS for room in rooms):
                self.missing_uids.set()
            if not rooms:
                await asyncio.sleep(1)
            rooms.sort(key=lambda room: not ws_metric_sampling.status_priority(room))
            for offset in range(0, len(rooms), BATCH_SIZE):
                next_request = loop.time() + 15
                await self._check_base(rooms[offset:offset + BATCH_SIZE])
                await asyncio.sleep(max(0.0, next_request - loop.time()))

    async def _check_base(self, batch: list[int]) -> None:
        revisions = {room: runtime_state.WS_SIGNAL_REVISIONS.get(room) for room in batch}
        rows = await bilibili_gateway.fetch_status_batch(batch)
        configured = set(room_config.get_room_ids())
        current = [room for room in batch if room in configured]
        if rows is None:
            self.uid_fallback.add(current)
            return
        by_room = {}
        for key, info in rows.items():
            if isinstance(info, dict) and str(info.get("room_id")) == key:
                by_room[key] = info
                if info.get("short_id"):
                    by_room[str(info["short_id"])] = info
        for room in current:
            info = by_room.get(str(room))
            if valid_room_status(info, room):
                self.uid_fallback.discard((room,))
                self.detail.discard((room,))
            if revisions[room] is runtime_state.WS_SIGNAL_REVISIONS.get(room):
                self.observe(room, info, False)

    async def poll_uids(self) -> None:
        while True:
            await self.uid_fallback.wait()
            by_uid: dict[int, dict[int, object]] = {}
            configured = set(room_config.get_room_ids())
            for room, token in self.uid_fallback.active.items():
                if room not in configured:
                    continue
                uid = runtime_state.ROOM_UIDS.get(room)
                if uid is None:
                    self.detail.add([room])
                else:
                    by_uid.setdefault(uid, {})[room] = token
            uids = list(by_uid)
            if not uids:
                await asyncio.sleep(1)
            for offset in range(0, len(uids), BATCH_SIZE):
                batch = {uid: by_uid[uid] for uid in uids[offset:offset + BATCH_SIZE]}
                requested = self._current_uid_groups(batch)
                if not requested:
                    continue
                revisions = {room: runtime_state.WS_SIGNAL_REVISIONS.get(room)
                             for rooms in requested.values() for room in rooms}
                rows = await bilibili_gateway.fetch_status_batch(list(requested), by_room=False)
                # Recovery invalidates the original tokens, even if the room fails again.
                for uid, rooms in self._current_uid_groups(requested).items():
                    if rows is None:
                        self.detail.add(rooms)
                    else:
                        info = rows.get(str(uid))
                        for room in rooms:
                            if valid_room_status(info, room):
                                self.detail.discard((room,))
                            if revisions[room] is runtime_state.WS_SIGNAL_REVISIONS.get(room):
                                self.observe(room, info, False)
                await asyncio.sleep(30 if len(uids) <= BATCH_SIZE else 15)

    def _current_uid_groups(self, batch: dict[int, dict[int, object]]) -> dict[int, dict[int, object]]:
        configured = set(room_config.get_room_ids())
        current = {}
        for uid, rooms in batch.items():
            valid = {
                room: token for room, token in rooms.items()
                if room in configured and self.uid_fallback.active.get(room) is token
                and runtime_state.ROOM_UIDS.get(room) == uid
            }
            if valid:
                current[uid] = valid
        return current

    async def poll_details(self) -> None:
        async for batch in self.detail.batches(1):
            room, token = next(iter(batch.items()))
            revision = runtime_state.WS_SIGNAL_REVISIONS.get(room)
            info = await bilibili_gateway._fetch_room_info(room, for_status=True)
            if self.detail.active.get(room) is token and revision is runtime_state.WS_SIGNAL_REVISIONS.get(room):
                self.observe(room, info, True)
            await asyncio.sleep(1)
