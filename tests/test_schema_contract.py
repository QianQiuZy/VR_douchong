"""SQLAlchemy schema compatibility with current and archived business tables.

Check table and column names, types, nullability, defaults, keys and indexes
so schema changes account for existing databases and monthly archives.
"""

from __future__ import annotations

from typing import Any

from sqlalchemy import (
    BigInteger,
    Date,
    DateTime,
    Integer,
    Numeric,
    String,
)


def _column_snapshot(column) -> dict[str, Any]:  # type: ignore[no-untyped-def]
    """Reduce a SQLAlchemy Column to a stable, comparable snapshot."""
    default = column.default.arg if column.default is not None else None
    return {
        "name": column.name,
        "type": type(column.type).__name__,
        "length": getattr(column.type, "length", None),
        "nullable": column.nullable,
        "primary_key": column.primary_key,
        "autoincrement": column.autoincrement is True,
        "default": default,
        "index": column.index or False,
    }


def _table_snapshot(table) -> dict[str, Any]:  # type: ignore[no-untyped-def]
    return {
        "name": table.name,
        "columns": [_column_snapshot(col) for col in table.columns],
        "primary_key": sorted(col.name for col in table.primary_key.columns),
        "indexes": sorted(
            (
                {"name": idx.name, "columns": [c.name for c in idx.columns], "unique": idx.unique}
                for idx in table.indexes
                if idx.name is not None
            ),
            key=lambda index: index["name"],
        ),
    }


class TestSchemaTablesAndColumns:
    def test_runtime_schema_does_not_force_new_danmaku_columns_onto_old_archives(
        self, monkeypatch
    ):
        from app import database

        statements: list[str] = []

        class _Inspector:
            def get_table_names(self) -> list[str]:
                return [
                    "live_session",
                    "live_session_15m_stats",
                    "live_session_15m_stats_202501",
                    "room_live_stats",
                    "room_live_stats_202501",
                    "room_stats_monthly",
                ]

            def get_columns(self, _table_name: str) -> list[dict[str, str]]:
                return []

        class _Connection:
            def execute(self, statement) -> None:
                statements.append(str(statement))

        class _Begin:
            def __enter__(self) -> _Connection:
                return _Connection()

            def __exit__(self, _exc_type, _exc, _traceback) -> bool:
                return False

        class _Engine:
            def begin(self) -> _Begin:
                return _Begin()

        monkeypatch.setattr(database, "inspect", lambda _engine: _Inspector())
        monkeypatch.setattr(database, "engine", _Engine())

        database.ensure_runtime_schema()

        for table in (
            "room_live_stats", "room_live_stats_202501",
            "live_session_15m_stats", "live_session_15m_stats_202501",
        ):
            for field, scale in (("gift", 1), ("guard", 0), ("super_chat", 0)):
                assert f"ALTER TABLE `{table}` ADD COLUMN `{field}` DECIMAL(20,{scale}) NOT NULL DEFAULT 0" in statements

        hot_changes = [sql for sql in statements if "`live_session_15m_stats`" in sql]
        archive_changes = [sql for sql in statements if "`live_session_15m_stats_202501`" in sql]
        for field in ("concurrency_total", "concurrency_area_ms", "concurrency_covered_ms", "concurrency_until_ms"):
            assert any(field in sql for sql in hot_changes)
            assert not any(field in sql for sql in archive_changes)
        assert "ALTER TABLE `live_session` ADD COLUMN `concurrency_integrated` INT NULL" in statements
        assert any("captain_danmaku_count" in sql for sql in hot_changes)
        assert all("captain_danmaku_count" not in sql for sql in archive_changes)
        assert all("admiral_danmaku_count" not in sql for sql in archive_changes)
        assert all("governor_danmaku_count" not in sql for sql in archive_changes)
        assert all("normal_danmaku_count" not in sql for sql in archive_changes)
        assert all("danmaku_user_count" not in sql for sql in archive_changes)
        assert all("emoticon_danmaku_count" not in sql for sql in archive_changes)

    def test_metadata_contains_existing_tables_and_entry_log(self, gift_module):
        assert sorted(gift_module.Base.metadata.tables.keys()) == [
            "attention",
            "danmaku_replay_cursor",
            "live_session",
            "live_session_15m_stats",
            "metric_archive_receipt",
            "payment_identity",
            "payment_receipt",
            "room_blind_box_monthly",
            "room_entry_log",
            "room_info",
            "room_live_stats",
            "room_stats_monthly",
            "super_chat_log",
        ]

    def test_room_info_columns(self, gift_module):
        table = gift_module.Base.metadata.tables["room_info"]
        assert [_column_snapshot(c) for c in table.columns] == [
            {
                "name": "room_id",
                "type": BigInteger.__name__,
                "length": None,
                "nullable": False,
                "primary_key": True,
                "autoincrement": False,
                "default": None,
                "index": False,
            },
            {
                "name": "anchor_name",
                "type": String.__name__,
                "length": 100,
                "nullable": False,
                "primary_key": False,
                "autoincrement": False,
                "default": None,
                "index": False,
            },
            {
                "name": "attention",
                "type": Integer.__name__,
                "length": None,
                "nullable": False,
                "primary_key": False,
                "autoincrement": False,
                "default": 0,
                "index": False,
            },
        ]

    def test_attention_columns_and_indexes(self, gift_module):
        table = gift_module.Base.metadata.tables["attention"]
        columns = {c.name: _column_snapshot(c) for c in table.columns}
        assert set(columns) == {
            "room_id",
            "date",
            "attention",
            "guard_1",
            "guard_2",
            "guard_3",
            "fans_count",
        }
        assert columns["room_id"]["type"] == BigInteger.__name__
        assert columns["date"]["type"] == Date.__name__
        assert columns["attention"]["type"] == Integer.__name__
        assert columns["attention"]["default"] is None
        assert columns["attention"]["nullable"] is True
        for metric in ("guard_1", "guard_2", "guard_3", "fans_count"):
            assert columns[metric]["type"] == Integer.__name__
            assert columns[metric]["default"] == 0
            assert columns[metric]["nullable"] is False
        assert sorted(idx.name for idx in table.indexes) == ["idx_attention_date"]
        assert {"room_id", "date"} == {c.name for c in table.primary_key.columns}

    def test_room_stats_monthly_columns_and_indexes(self, gift_module):
        table = gift_module.Base.metadata.tables["room_stats_monthly"]
        columns = {c.name: _column_snapshot(c) for c in table.columns}
        assert set(columns) == {
            "room_id",
            "month",
            "gift",
            "guard",
            "super_chat",
            "payer_count",
            "danmaku_user_count",
            "danmaku_status",
            "danmaku_top1_ratio",
            "danmaku_top5_ratio",
            "danmaku_top10_ratio",
            "danmaku_top1pct_ratio",
            "danmaku_count",
            "captain_danmaku_count",
            "admiral_danmaku_count",
            "governor_danmaku_count",
            "normal_danmaku_count",
            "emoticon_danmaku_count",
            "whale_top1_amount",
            "whale_top1_ratio",
            "whale_top5_amount",
            "whale_top5_ratio",
            "whale_top10_amount",
            "whale_top10_ratio",
            "whale_top1pct_amount",
            "whale_top1pct_ratio",
            "whale_total_revenue",
            "whale_attributed_revenue",
            "whale_unattributed_revenue",
            "whale_payer_count",
            "whale_status",
            "whale_metric_version",
            "whale_calculated_at",
        }
        assert columns["month"]["type"] == String.__name__
        assert columns["month"]["length"] == 6
        for metric in ("gift", "guard", "super_chat"):
            assert columns[metric]["type"] == Numeric.__name__
            assert columns[metric]["default"] == 0.0
        assert columns["payer_count"]["type"] == Integer.__name__
        assert columns["payer_count"]["default"] == 0
        for metric in (
            "danmaku_count",
            "captain_danmaku_count",
            "admiral_danmaku_count",
            "governor_danmaku_count",
            "normal_danmaku_count",
        ):
            assert columns[metric]["type"] == Integer.__name__
            assert columns[metric]["default"] == 0
            assert columns[metric]["nullable"] is True
        for metric in (
            "whale_top1_amount",
            "whale_top5_amount",
            "whale_top10_amount",
            "whale_top1pct_amount",
            "whale_total_revenue",
            "whale_attributed_revenue",
            "whale_unattributed_revenue",
        ):
            assert columns[metric]["type"] == BigInteger.__name__
            assert columns[metric]["default"] == 0
            assert columns[metric]["nullable"] is False
        for metric in (
            "whale_top1_ratio",
            "whale_top5_ratio",
            "whale_top10_ratio",
            "whale_top1pct_ratio",
        ):
            assert columns[metric]["type"] == Numeric.__name__
            assert columns[metric]["nullable"] is True
        assert columns["whale_payer_count"]["type"] == Integer.__name__
        assert columns["whale_payer_count"]["default"] == 0
        assert columns["whale_status"]["type"] == String.__name__
        assert columns["whale_status"]["length"] == 16
        assert columns["whale_status"]["nullable"] is True
        assert columns["whale_metric_version"]["type"] == Integer.__name__
        assert columns["whale_metric_version"]["default"] == 1
        assert columns["whale_calculated_at"]["nullable"] is True
        assert {"room_id", "month"} == {c.name for c in table.primary_key.columns}
        assert sorted(idx.name for idx in table.indexes) == ["idx_rsm_month"]

    def test_room_blind_box_monthly_has_autoincrement_id(self, gift_module):
        table = gift_module.Base.metadata.tables["room_blind_box_monthly"]
        columns = {c.name: _column_snapshot(c) for c in table.columns}
        assert columns["id"]["primary_key"] is True
        assert columns["id"]["autoincrement"] is True
        for metric in ("blind_box_count", "blind_box_profit"):
            assert columns[metric]["type"] == Integer.__name__
            assert columns[metric]["default"] == 0
        index_specs = {(idx.name, tuple(c.name for c in idx.columns), idx.unique) for idx in table.indexes}
        assert index_specs == {
            ("idx_rbbm_month", ("month",), False),
            ("idx_rbbm_room_month", ("room_id", "month"), True),
        }

    def test_room_live_stats_columns_pk_indexes(self, gift_module):
        table = gift_module.Base.metadata.tables["room_live_stats"]
        columns = {c.name: _column_snapshot(c) for c in table.columns}
        assert set(columns) == {
            "room_id",
            "date",
            "duration",
            "invalid_live_seconds",
            "gift",
            "guard",
            "super_chat",
            "payer_count",
            "steel_coin_count",
        }
        assert columns["duration"]["type"] == Integer.__name__
        assert columns["duration"]["default"] == 0
        for metric, scale in (("gift", 1), ("guard", 0), ("super_chat", 0)):
            assert columns[metric]["type"] == Numeric.__name__
            assert (table.c[metric].type.precision, table.c[metric].type.scale) == (20, scale)
            assert columns[metric]["default"] == 0
        for metric in ("payer_count", "steel_coin_count", "invalid_live_seconds"):
            assert columns[metric]["type"] == Integer.__name__
            assert columns[metric]["default"] == 0
        assert {"room_id", "date"} == {c.name for c in table.primary_key.columns}
        assert sorted(idx.name for idx in table.indexes) == ["idx_rls_date"]

    def test_live_session_columns_and_indexes(self, gift_module):
        table = gift_module.Base.metadata.tables["live_session"]
        columns = {c.name: _column_snapshot(c) for c in table.columns}
        # Full column set the plan freezes.
        expected_names = {
            "id",
            "room_id",
            "start_time",
            "end_time",
            "title",
            "gift",
            "guard",
            "super_chat",
            "month",
            "blind_box_count",
            "blind_box_profit",
            "danmaku_user_count",
            "danmaku_status",
            "danmaku_top1_ratio",
            "danmaku_top5_ratio",
            "danmaku_top10_ratio",
            "danmaku_top1pct_ratio",
            "danmaku_count",
            "captain_danmaku_count",
            "admiral_danmaku_count",
            "governor_danmaku_count",
            "normal_danmaku_count",
            "emoticon_danmaku_count",
            "payer_count",
            "duration_valid",
            "concurrency_integrated",
            "duration_ledger",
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
        }
        assert set(columns) == expected_names
        assert columns["id"]["primary_key"] is True
        assert columns["id"]["autoincrement"] is True
        assert columns["room_id"]["nullable"] is False
        assert columns["start_time"]["type"] == DateTime.__name__
        assert columns["end_time"]["type"] == DateTime.__name__
        assert columns["end_time"]["nullable"] is True
        assert columns["title"]["type"] == String.__name__
        assert columns["title"]["length"] == 255
        assert columns["title"]["default"] == ""
        assert columns["month"]["type"] == String.__name__
        assert columns["month"]["length"] == 6
        assert columns["payer_count"]["type"] == Integer.__name__
        assert columns["payer_count"]["default"] == 0
        assert columns["duration_valid"]["default"] == 1
        assert columns["duration_valid"]["nullable"] is False
        assert columns["duration_ledger"]["nullable"] is True
        # start_* / end_* snapshots are nullable Integers.
        for name in (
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
        ):
            assert columns[name]["type"] == Integer.__name__
            assert columns[name]["nullable"] is True
        assert columns["avg_concurrency"]["type"] == Numeric.__name__
        assert table.c.avg_concurrency.type.scale == 2
        assert columns["avg_concurrency"]["nullable"] is True
        assert columns["max_concurrency"]["type"] == Integer.__name__
        assert columns["max_concurrency"]["nullable"] is True
        index_specs = {(idx.name, tuple(c.name for c in idx.columns)) for idx in table.indexes}
        assert index_specs == {
            ("idx_ls_room_month", ("room_id", "month")),
            ("idx_ls_room_month_start", ("room_id", "month", "start_time")),
            ("ix_live_session_room_id", ("room_id",)),
            ("ix_live_session_month", ("month",)),
        }

    def test_live_session_15m_stats_columns_and_indexes(self, gift_module):
        table = gift_module.Base.metadata.tables["live_session_15m_stats"]
        columns = {c.name: _column_snapshot(c) for c in table.columns}
        assert set(columns) == {
            "session_id",
            "bucket_index",
            "room_id",
            "month",
            "start_time",
            "end_time",
            "gift",
            "guard",
            "super_chat",
            "blind_box_count",
            "blind_box_profit",
            "danmaku_user_count",
            "danmaku_count",
            "captain_danmaku_count",
            "admiral_danmaku_count",
            "governor_danmaku_count",
            "normal_danmaku_count",
            "emoticon_danmaku_count",
            "avg_concurrency",
            "max_concurrency",
            "concurrency_total",
            "concurrency_area_ms",
            "concurrency_covered_ms",
            "concurrency_until_ms",
            "sample_count",
            "payer_count",
        }
        assert {c.name for c in table.primary_key.columns} == {"session_id", "bucket_index"}
        for name in ("gift", "guard", "super_chat"):
            assert columns[name]["type"] == Numeric.__name__
            assert columns[name]["default"] == 0.0
        for name in (
            "blind_box_count",
            "blind_box_profit",
            "danmaku_count",
            "captain_danmaku_count",
            "admiral_danmaku_count",
            "governor_danmaku_count",
            "normal_danmaku_count",
            "sample_count",
            "payer_count",
        ):
            assert columns[name]["type"] == Integer.__name__
            assert columns[name]["default"] == 0
        for name in (
            "captain_danmaku_count",
            "admiral_danmaku_count",
            "governor_danmaku_count",
            "normal_danmaku_count",
        ):
            assert columns[name]["nullable"] is True
        assert table.c.avg_concurrency.type.scale == 2
        assert columns["avg_concurrency"]["nullable"] is True
        assert columns["max_concurrency"]["nullable"] is True
        assert sorted(idx.name for idx in table.indexes) == [
            "idx_ls15_room_month_start",
            "ix_live_session_15m_stats_month",
            "ix_live_session_15m_stats_room_id",
        ]

    def test_super_chat_log_columns_and_indexes(self, gift_module):
        table = gift_module.Base.metadata.tables["super_chat_log"]
        columns = {c.name: _column_snapshot(c) for c in table.columns}
        assert set(columns) == {"id", "room_id", "uname", "uid", "send_time", "price", "message"}
        assert columns["id"]["primary_key"] is True
        assert columns["id"]["autoincrement"] is True
        assert columns["uname"]["type"] == String.__name__
        assert columns["uname"]["length"] == 100
        assert columns["uid"]["type"] == BigInteger.__name__
        assert columns["message"]["type"] == String.__name__
        assert columns["message"]["length"] == 500
        assert columns["price"]["type"] == Numeric.__name__
        assert (table.c.price.type.precision, table.c.price.type.scale) == (20, 0)
        index_specs = {(idx.name, tuple(c.name for c in idx.columns)) for idx in table.indexes}
        assert index_specs == {
            ("idx_scl_room_time", ("room_id", "send_time")),
            ("idx_scl_uid_time", ("uid", "send_time")),
            ("ix_super_chat_log_room_id", ("room_id",)),
            ("ix_super_chat_log_send_time", ("send_time",)),
        }
