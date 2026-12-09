from __future__ import annotations

import asyncio
from types import SimpleNamespace

from app import bootstrap, gift


def test_archive_scheduler_current_dispatch_order(monkeypatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(bootstrap.archive_service, "closed_session_ids", lambda _cutoff: (1,))

    async def fake_to_thread(job, *_args, **_kwargs):
        calls.append(job.__name__)
        if job is bootstrap.archive_service.closed_session_ids:
            return (1,)

    monkeypatch.setattr(bootstrap, "_archive_io", fake_to_thread)

    # Given: archive thread dispatch is replaced with a side-effect-free recorder.
    # When: one monthly archive operation is run directly.
    asyncio.run(bootstrap._archive_month("202601"))

    # Then: dependent records are archived before their live sessions.
    assert calls == [
        "archive_super_chat_log",
        "archive_room_live_stats",
        "archive_attention",
        "archive_room_entry_log",
        "archive_whale_month",
        "archive_danmaku_metrics",
        "<lambda>",
        "archive_live_session",
        "refresh_retention",
    ]


def test_historical_15m_metadata_currently_controls_null_columns(monkeypatch) -> None:
    from app import api_app

    captured: dict[str, str] = {}

    class Result:
        def fetchall(self) -> list[tuple[int, ...]]:
            return []

    class Session:
        def execute(self, statement, _parameters):
            captured["sql"] = str(statement)
            return Result()

    monkeypatch.setattr(gift, "sc_log_table_exists", lambda _table_name: True)
    monkeypatch.setattr(
        api_app,
        "inspect",
        lambda _engine: SimpleNamespace(get_columns=lambda _table_name: []),
    )

    # Given: an old archive table with no optional danmaku columns.
    # When: its 15-minute metadata is rendered.
    api_app._session_15m_stats(Session(), 99, "202601")

    # Then: the existing response-shaping SQL selects null placeholders.
    assert "NULL AS captain_danmaku_count" in captured["sql"]
    assert "NULL AS normal_danmaku_count" in captured["sql"]
