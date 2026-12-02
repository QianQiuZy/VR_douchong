"""Schedule first connections from the same status observations used by the collector."""

import asyncio
import datetime
from collections.abc import Awaitable, Callable, Coroutine

from . import room_config, runtime_state


def reported_start(info: dict, now: datetime.datetime) -> datetime.datetime | None:
    raw = info.get("live_time")
    try:
        if str(raw).isdigit() and int(raw) > 0:
            start = datetime.datetime.fromtimestamp(int(raw))
        else:
            # get_info supplies a Shanghai wall-clock string.
            start = datetime.datetime.strptime(str(raw), "%Y-%m-%d %H:%M:%S")
            start = start.replace(tzinfo=runtime_state.SHANGHAI).astimezone().replace(tzinfo=None)
        return start if 946684800 <= start.timestamp() and start <= now else None
    except (ValueError, OverflowError, OSError):
        return None


class StartupRooms:
    def __init__(self) -> None:
        self.inventory_ready = asyncio.Event()
        self.changed = asyncio.Event()
        self.live_rooms: set[int] = set()
        self.finished = False

    def is_live(self, room_id: int) -> bool:
        return (room_id in self.live_rooms and room_id not in runtime_state.LOCKED_ROOM_UNTIL
                and room_id not in runtime_state.FORCED_OFFLINE_AT)

    async def connect(
        self, start_client: Callable[[int], Awaitable[None]],
        supervise: Callable[[int, asyncio.Lock], Coroutine], auth_timeout: float,
    ) -> None:
        pending = dict.fromkeys(room_config.get_room_ids())
        runtime_state.ROOMS_AWAITING_FIRST_AUTH.update(pending)
        lock = asyncio.Lock()
        loop = asyncio.get_running_loop()
        deadlines: dict[int, float] = {}
        try:
            await self.inventory_ready.wait()
            async with asyncio.TaskGroup() as tasks:
                while True:
                    async with lock:
                        self.changed.clear()
                        configured = set(room_config.get_room_ids())
                        for room in pending.keys() - configured:
                            del pending[room]
                            runtime_state.ROOMS_AWAITING_FIRST_AUTH.discard(room)
                        now = loop.time()
                        deadlines = {room: until for room, until in deadlines.items()
                                     if room in configured and room in runtime_state.ROOMS_AWAITING_FIRST_AUTH and until > now}
                        room = next((r for r in pending if self.is_live(r)), None)
                        if room is None and not any(self.is_live(r) for r in deadlines):
                            room = next(iter(pending), None)
                        if room is not None:
                            if room not in runtime_state.ROOM_CLIENTS:
                                await start_client(room)
                            del pending[room]
                            task = tasks.create_task(supervise(room, lock))
                            task.add_done_callback(lambda _: self.changed.set())
                            deadlines[room] = loop.time() + auth_timeout
                            await asyncio.sleep(3)
                            continue
                    if not deadlines and not pending:
                        if runtime_state.STARTUP_ATTENTION_READY is not None:
                            runtime_state.STARTUP_ATTENTION_READY.set()
                        self.finished = True
                        return
                    timeout = min(deadlines.values()) - now if deadlines else None
                    try:
                        await asyncio.wait_for(self.changed.wait(), timeout=timeout)
                    except TimeoutError:
                        pass
        finally:
            runtime_state.ROOMS_AWAITING_FIRST_AUTH.difference_update(pending)
