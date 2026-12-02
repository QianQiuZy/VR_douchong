"""Batch status polling and the two independently paced 412 fallbacks."""

import asyncio
from collections.abc import AsyncIterator, Callable, Iterable
from itertools import islice

from . import bilibili_gateway, room_config, runtime_state

BATCH_SIZE = 100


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

    async def batches(self, size: int) -> AsyncIterator[dict[int, object]]:
        served = set()
        while True:
            if not self.active:
                served.clear()
                self.ready.clear()
                await self.ready.wait()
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
        self.base = _FallbackRooms()
        self.detail = _FallbackRooms()
        self.missing_uids = asyncio.Event()

    async def run(self) -> None:
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(self.resolve_uids())
            tasks.create_task(self.poll_base())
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
        while True:
            rooms = room_config.get_room_ids()
            removed = self.base.active.keys() - rooms
            self.base.discard(removed)
            self.detail.discard(removed)
            by_uid: dict[int, list[int]] = {}
            for room in rooms:
                uid = runtime_state.ROOM_UIDS.get(room)
                if uid is not None:
                    by_uid.setdefault(uid, []).append(room)
                else:
                    self.missing_uids.set()
            uids = list(by_uid)
            if not uids:
                await asyncio.sleep(1)
            for offset in range(0, len(uids), BATCH_SIZE):
                batch = uids[offset:offset + BATCH_SIZE]
                blocked, rows = await bilibili_gateway.fetch_status_batch(batch)
                configured = set(room_config.get_room_ids())
                requested = {room: uid for uid in batch for room in by_uid[uid]
                             if room in configured and runtime_state.ROOM_UIDS.get(room) == uid}
                if blocked:
                    self.base.add(requested)
                else:
                    if rows is not None:
                        self.base.discard(requested)
                        self.detail.discard(requested)
                    for room, uid in requested.items():
                        if rows is not None or room not in self.base.active:
                            self.observe(room, rows.get(str(uid)) if rows is not None else None, False)
                await asyncio.sleep(30 if len(uids) <= BATCH_SIZE else 15)

    async def poll_base(self) -> None:
        loop = asyncio.get_running_loop()
        async for batch in self.base.batches(BATCH_SIZE):
            next_request = loop.time() + 15
            await self._check_base(batch)
            await asyncio.sleep(max(0.0, next_request - loop.time()))

    async def _check_base(self, batch: dict[int, object]) -> None:
        blocked, rows = await bilibili_gateway.fetch_status_batch(list(batch), by_room=True)
        # A successful higher tier invalidates queued and in-flight results from this tier.
        current = [room for room, token in batch.items() if self.base.active.get(room) is token]
        if blocked:
            self.detail.add(current)
            return
        if rows is None:
            for room in current:
                if room not in self.detail.active:
                    self.observe(room, None, False)
            return
        self.detail.discard(current)
        by_room = {}
        for key, info in rows.items():
            if isinstance(info, dict) and str(info.get("room_id")) == key:
                by_room[key] = info
                if info.get("short_id"):
                    by_room[str(info["short_id"])] = info
        for room in current:
            self.observe(room, by_room.get(str(room)), False)

    async def poll_details(self) -> None:
        async for batch in self.detail.batches(1):
            room, token = next(iter(batch.items()))
            info = await bilibili_gateway._fetch_room_info(room, for_status=True)
            if self.detail.active.get(room) is token:
                self.observe(room, info, True)
            await asyncio.sleep(1)
