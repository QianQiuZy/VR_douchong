import datetime
import time
from collections import Counter
from types import SimpleNamespace

import pytest
from redis import ConnectionError

from app import SenderBatch, danmaku_metrics, redis_metrics, runtime_state, whale_metrics, ws_metric_sampling
from app.redis_retention import ARCHIVED_DETAIL_SECONDS


def test_payment_pipeline_lost_reply_keeps_membership_and_retention():
    client = redis_metrics._client
    from unittest.mock import patch

    today = datetime.datetime.now(runtime_state.SHANGHAI).date()
    month = today.strftime("%Y%m")

    def register(uid):
        return redis_metrics.register_payer(701, 77, 0, uid, today, month, True, strict=True)

    raw = client.pipeline

    class DropReply:
        def __enter__(self):
            self.pipe = raw(transaction=False)
            return self

        def __exit__(self, *_):
            self.pipe.reset()

        def __getattr__(self, name):
            return getattr(self.pipe, name)

        def execute(self):
            self.pipe.execute()
            raise ConnectionError("reply lost")

    with patch.object(client, "pipeline", side_effect=lambda **_: DropReply()) as calls:
        with pytest.raises(ConnectionError):
            register(1)
        assert calls.call_count == 1

    result = register(1)
    for scope in (result.daily, result.monthly, result.session, result.bucket, result.steel_coin):
        assert scope.size == 1 and not scope.added
    paid = f"vr:payer:day:{today:%Y%m%d}:701"
    archived_at = int(time.time())
    steel = f"vr:steel:{today:%Y%m%d}:701"
    assert client.ttl(paid) == client.ttl(steel) == -1
    assert redis_metrics.expire_archived({paid: (1, archived_at), steel: (1, archived_at)}) == {paid, steel}
    expires = client.expiretime(paid)
    assert expires == client.expiretime(steel) == archived_at + 3 * 86400
    register(1)
    redis_metrics.expire_archived({paid: (1, archived_at + 86400)})
    assert client.expiretime(paid) == expires

    register(2)
    assert client.ttl(paid) == -1
    assert redis_metrics.expire_archived({paid: (1, archived_at)}) == set()
    redis_metrics.expire_archived({paid: (2, archived_at + 86400)})
    assert client.expiretime(paid) == expires + 86400

    client.expireat(paid, archived_at - 1)
    assert register(3).daily.size is None
    assert not client.exists(paid)


def test_legacy_steel_switches_at_shanghai_midnight():
    client = redis_metrics._client
    date = datetime.datetime.now(runtime_state.SHANGHAI).date()
    cutover = date + datetime.timedelta(days=1)
    client.sadd(f"vr:steel:{date:%Y%m%d}", 5)
    result = redis_metrics.register_payer(11, None, None, 5, date, date.strftime("%Y%m"), True)
    assert result.steel_coin.legacy and not result.steel_coin.added
    assert client.get("vr:steel:room-cutover") == cutover.strftime("%Y%m%d")
    for room in (11, 12):
        result = redis_metrics.register_payer(room, None, None, 5, cutover, cutover.strftime("%Y%m"), True)
        assert result.steel_coin.added and not result.steel_coin.legacy and result.steel_coin.size == 1


def test_legacy_steel_retention_follows_rearchive_but_not_token_replay():
    client = redis_metrics._client
    today = datetime.datetime.now(runtime_state.SHANGHAI).date()
    key = f"vr:steel:{today:%Y%m%d}"
    events = key + ":events"
    client.sadd(key, 5)

    def register(uid, token):
        return redis_metrics.register_payer(11, None, None, uid, today, today.strftime("%Y%m"),
                                           True, strict=True, payment_token=token).steel_coin

    assert register(6, "first").added
    stamp = int(time.time()) - 86400
    redis_metrics.expire_archived({key: (2, stamp)})
    assert client.expiretime(key) == client.expiretime(events) == stamp + 3 * 86400
    assert register(7, "late").added
    assert client.ttl(key) == client.ttl(events) == -1
    redis_metrics.expire_archived({key: (3, stamp + 86400)})
    assert register(7, "late").added  # The stored result is replayed without a new member.
    assert client.expiretime(key) == client.expiretime(events) == stamp + 4 * 86400


def test_whale_zset_upgrade_archive_retry_and_post_expiration():
    client = whale_metrics._client
    month, room = "202610", 801
    dedupe, uid, totals, state, rank, _ = whale_metrics._keys(room, month)
    client.hset(uid, mapping={str(i): 1000 + i for i in range(1, 501)})
    total = sum(1000 + i for i in range(1, 501))
    client.hset(totals, mapping={"total_revenue": total + 100, "unattributed_revenue": 100})
    client.sadd(dedupe, "previous")
    assert whale_metrics.get_live_whale_metrics(room, month).payer_count == 500
    assert client.zcard(rank) == 500
    assert whale_metrics.begin_whale_archive(room, month)
    assert whale_metrics.record_whale_revenue(room, month, 500, 1, "new", "gift")
    assert not whale_metrics.finish_whale_archive(room, month)
    assert client.ttl(totals) == -1
    assert whale_metrics.begin_whale_archive(room, month)
    stamp = int(time.time())
    assert whale_metrics.finish_whale_archive(room, month, stamp)
    assert not whale_metrics.begin_whale_archive(room, month)
    assert all(client.expiretime(key) == stamp + ARCHIVED_DETAIL_SECONDS
               for key in (dedupe, uid, totals, state, rank))
    result = whale_metrics.get_live_whale_metrics(room, month)
    assert result.top1_amount == 1501 and result.top1pct_count == 5
    assert (result.total_revenue, result.unattributed_revenue) == (total + 101, 100)
    client.delete(dedupe, uid, totals, state, rank)
    assert not whale_metrics.record_whale_revenue(room, month, 1, 1, "extremely-late", "gift")
    assert not whale_metrics.begin_whale_archive(room, month)
    assert not client.exists(totals, state)


@pytest.mark.parametrize("ranked", [False, True])
def test_danmaku_archive_expiry_does_not_recreate_incomplete_history(ranked):
    metrics = danmaku_metrics
    base = metrics.tracking_start()
    scope = metrics.Scope("session:990" if ranked else "bucket:990:0", base, ranked)
    old = SenderBatch(Counter({5: 2}), "old")
    assert metrics.record(scope, old).total == 2
    users_key = f"{metrics.PREFIX}:users:{scope.key}"
    rank_key = f"{metrics.PREFIX}:rank:{scope.key}"
    stamp = int(time.time())
    assert metrics.expire_archived(scope.key, 2, stamp, ranked=ranked)
    assert metrics.users.expiretime(users_key) == stamp + ARCHIVED_DETAIL_SECONDS
    assert metrics.record(scope, old).total == 2
    metrics.expire_archived(scope.key, 2, stamp + 60, ranked=ranked)
    assert metrics.users.expiretime(users_key) == stamp + ARCHIVED_DETAIL_SECONDS
    assert metrics.record(scope, SenderBatch(Counter({5: 1, 6: 1}), "new")).total == 4
    assert metrics.users.ttl(users_key) == -1
    assert metrics.expire_archived(scope.key, 4, stamp + 60, ranked=ranked)
    assert metrics.users.expiretime(users_key) == stamp + 60 + ARCHIVED_DETAIL_SECONDS
    if ranked:
        assert metrics.ranks.expiretime(rank_key) == stamp + 60 + ARCHIVED_DETAIL_SECONDS
    metrics.users.delete(users_key, f"{users_key}:state")
    assert metrics.record(scope, SenderBatch(Counter({7: 1}), "late")) is None
    assert not metrics.users.exists(users_key)


def test_socket_samples_require_agreement_and_fall_back_on_disconnect(monkeypatch):
    now = [0]
    status = {"authenticated": True, "connected_at": "one"}
    monkeypatch.setitem(runtime_state.ROOM_CLIENTS, 1, SimpleNamespace(health_snapshot=lambda: status))
    monkeypatch.setattr(ws_metric_sampling, "_samples", {})
    monkeypatch.setattr(ws_metric_sampling, "monotonic", lambda: now[0])

    for metric in ("concurrency", "fans"):
        for i in range(ws_metric_sampling.MATCHING_SAMPLES):
            now[0] += 1
            ws_metric_sampling.pushed(1, metric, i)
            ws_metric_sampling.compare(1, metric, i)
        assert ws_metric_sampling.calibrated(1, metric) == i
        now[0] += 1
        ws_metric_sampling.pushed(1, metric, 0)
        ws_metric_sampling.compare(1, metric, 50)
        assert ws_metric_sampling.calibrated(1, metric) is None
    status["authenticated"] = False
    assert ws_metric_sampling.calibrated(1, "concurrency") is None


def test_payment_writer_recovers_admitted_work_and_keeps_room_fifo(monkeypatch, tmp_path):
    import asyncio

    from app import payment_writer
    from app.repositories.payments import Payment

    room = 3_000_000_011
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    when = datetime.datetime.now()
    events = [Payment.create(room, when, i, "gift", i, (f"event:{i}",)) for i in range(1, 4)]
    seen = []

    def unavailable(event):
        seen.append(event.token)
        raise OSError("synthetic MySQL failure")

    async def exercise():
        monkeypatch.setattr(payment_writer, "commit_payment", unavailable)
        worker = payment_writer.PaymentWriter(workers=1, capacity=4)
        await worker.start()
        await worker.submit(events)
        await worker.close(timeout=0.05)
        assert seen and set(seen) == {events[0].token}
        replayed = []

        def commit(event):
            replayed.append(event.token)
            return True, False

        monkeypatch.setattr(payment_writer, "commit_payment", commit)
        next_worker = payment_writer.PaymentWriter(workers=1, capacity=4)
        await next_worker.start()
        await next_worker.close()
        assert replayed == [event.token for event in events]
        assert payment_writer._load() == []

    asyncio.run(exercise())


def test_payment_shutdown_journals_work_waiting_for_space_even_when_database_is_down(monkeypatch, tmp_path):
    import asyncio
    import sqlite3
    import threading

    from app import payment_writer
    from app.repositories.payments import Payment

    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    room = 3_000_000_011
    when = datetime.datetime.now()
    events = [Payment.create(room, when, i, "gift", 1000, ()) for i in range(4)]
    store = payment_writer._store
    allow_store = threading.Event()
    journal_attempted = threading.Event()

    def blocked_store(entries):
        if entries[0][1] != events[0] and not allow_store.is_set():
            journal_attempted.set()
            raise sqlite3.OperationalError("journal busy")
        store(entries)

    def unavailable(_event):
        raise OSError("database unavailable")

    monkeypatch.setattr(payment_writer, "_store", blocked_store)
    monkeypatch.setattr(payment_writer, "commit_payment", unavailable)

    async def exercise():
        worker = payment_writer.PaymentWriter(workers=1, capacity=1)
        await worker.start()
        await worker.submit(events[:1])
        waiting = worker.submit_later(events[1:3])
        await asyncio.sleep(0)
        assert not waiting.done()

        async def deferred():
            await asyncio.sleep(0)
            worker.submit_later(events[3:])

        worker.track(deferred())
        shutdown = asyncio.create_task(worker.close(timeout=0.01))
        try:
            assert await asyncio.to_thread(journal_attempted.wait, 2)
            with pytest.raises(TimeoutError):
                await asyncio.wait_for(asyncio.shield(shutdown), timeout=0.03)
        finally:
            allow_store.set()
            await asyncio.wait_for(shutdown, timeout=3)
        expected = [event.token for event in events]
        assert [event.token for _, event in payment_writer._load()] == expected
        replayed = []

        def commit(event):
            replayed.append(event.token)
            return True, False

        monkeypatch.setattr(payment_writer, "commit_payment", commit)
        restarted = payment_writer.PaymentWriter(workers=1, capacity=1)
        await restarted.start()
        await restarted.close()
        assert replayed == expected
        assert payment_writer._load() == []

    asyncio.run(exercise())


def test_payment_journal_drops_legacy_rnd_alias_for_gifts(monkeypatch, tmp_path):
    from contextlib import closing

    from app import collection_journal, payment_writer
    from app.repositories.payments import Payment

    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    when = datetime.datetime.now()
    gift = Payment.create(1, when, 2, "gift", 1000, ("gift:tid:4:0", "gift:rnd:4:0"))
    guard = Payment.create(1, when, 2, "guard", 198000, ("guard:payflow", "guard:award:lot:2"))
    with closing(collection_journal.connect_journal(collection_journal.journal_path())) as db, db:
        db.execute("CREATE TABLE payment_work (seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE, event TEXT NOT NULL)")
        db.execute("INSERT INTO payment_work(id,event) VALUES (?,?)", ("gift", payment_writer._encode(gift)))
    payment_writer._store([("guard", guard)])
    replayed = {ident: (event.token, tuple(event.identities)) for ident, event in payment_writer._load()}
    assert replayed == {"gift": (gift.token, gift.identities[:1]), "guard": (guard.token, guard.identities)}


@pytest.mark.parametrize("mysql_down", [False, True])
def test_payment_shutdown_is_bounded_when_journal_cannot_be_written(monkeypatch, tmp_path, caplog, mysql_down):
    import asyncio
    import sqlite3
    import threading

    from app import payment_writer
    from app.repositories.payments import Payment

    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    attempted = threading.Event()
    persisted = []

    def unwritable(_entries):
        attempted.set()
        raise sqlite3.OperationalError("permanent journal failure")

    def persist(event):
        if mysql_down:
            raise OSError("MySQL unavailable")
        persisted.append(event.token)
        return True, False

    monkeypatch.setattr(payment_writer, "_store", unwritable)
    monkeypatch.setattr(payment_writer, "commit_payment", persist)
    events = [Payment.create(301, datetime.datetime.now(), uid, "gift", 5000, ()) for uid in (1, 2)]

    async def exercise():
        worker = payment_writer.PaymentWriter(workers=1, capacity=1)
        await worker.start()
        worker.submit_later(events)
        assert await asyncio.to_thread(attempted.wait, 1)
        await asyncio.wait_for(worker.close(timeout=0.2, journal_timeout=0.02), timeout=1)

    asyncio.run(exercise())
    assert persisted == ([] if mysql_down else [event.token for event in events])
    if mysql_down:
        assert "未确认持久化 events=2" in caplog.text


@pytest.mark.parametrize(("stage", "error", "isolation_fails"), [
    ("persist", ValueError, False),
    ("delete", RuntimeError, False),
    ("persist", TypeError, True),
])
def test_payment_writer_keeps_shard_running_after_unexpected_error(
    monkeypatch, tmp_path, caplog, stage, error, isolation_fails,
):
    import asyncio
    from contextlib import closing

    from app import payment_writer
    from app.repositories.payments import Payment

    room = 3_000_000_011
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(tmp_path / "rooms.json"))
    first, following = [
        Payment.create(room, datetime.datetime(2026, 12, 9), uid, "gift", 5000, ())
        for uid in (1, 2)
    ]
    persisted = []
    delete = payment_writer._delete
    deletes = []

    def persist(event):
        if stage == "persist" and event.token == first.token:
            raise error()
        persisted.append(event.token)
        return True, False

    def delete_work(ident):
        deletes.append(ident)
        if stage == "delete" and len(deletes) == 1:
            raise error()
        delete(ident)

    def reject_isolation(*_):
        raise RuntimeError()

    monkeypatch.setattr(payment_writer, "commit_payment", persist)
    monkeypatch.setattr(payment_writer, "_delete", delete_work)
    if isolation_fails:
        monkeypatch.setattr(payment_writer, "_quarantine", reject_isolation)

    async def exercise():
        worker = payment_writer.PaymentWriter(workers=1, capacity=1)
        await worker.start()
        try:
            async with asyncio.timeout(3):
                await worker.submit([first, following])
                await worker.queues[0].join()
            assert not worker.workers[0].done()
            assert not worker.pending
        finally:
            await worker.close(timeout=0)

    asyncio.run(exercise())

    assert persisted == ([first.token] if stage == "delete" else []) + [following.token]
    assert any(f"room_id={room}" in line and f"stage={stage}" in line
               and f"error_type={error.__name__}" in line for line in caplog.messages)
    if isolation_fails:
        assert [event.token for _, event in payment_writer._load()] == [first.token]
        assert "隔离失败" in caplog.text
    else:
        assert payment_writer._load() == []
        with closing(payment_writer._open()) as db:
            row, = db.execute("SELECT event, stage, error_type FROM payment_quarantine").fetchall()
        assert (payment_writer._decode(row[0]).token, *row[1:]) == (first.token, stage, error.__name__)


def test_sqlite_wal_readers_survive_a_write_lock_and_writes_wait(tmp_path):
    import threading
    from contextlib import closing

    from app.danmaku_recovery import connect_journal

    file = tmp_path / "journal.sqlite3"
    waiting, wrote = threading.Event(), threading.Event()

    def write():
        with closing(connect_journal(file)) as conn, conn:
            waiting.set()
            conn.execute("INSERT INTO pending VALUES (2)")
        wrote.set()

    with closing(connect_journal(file)) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone() == ("wal",)
        conn.execute("CREATE TABLE pending (item INTEGER)")
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("INSERT INTO pending VALUES (1)")
        thread = threading.Thread(target=write)
        thread.start()
        try:
            assert waiting.wait(1)
            with closing(connect_journal(file)) as reader:
                assert reader.execute("SELECT * FROM pending").fetchall() == []
            assert not wrote.wait(0.03)
        finally:
            conn.commit()
            thread.join(2)
        assert wrote.is_set()
        assert conn.execute("SELECT item FROM pending ORDER BY item").fetchall() == [(1,), (2,)]


def test_room_input_accepts_unsigned_bigint_in_api_and_config(monkeypatch, tmp_path):
    from app import api_app, room_config

    large = 2**64 - 1
    rooms_path = tmp_path / "rooms.json"
    monkeypatch.setattr(runtime_state, "ROOMS_JSON_PATH", str(rooms_path))
    monkeypatch.setattr(runtime_state, "ROOM_IDS", [])
    monkeypatch.setattr(runtime_state, "ROOM_ANCHORS", {})

    room, name, error = api_app._parse_room_payload({"room_id": str(large), "room_anchors": "large"})
    assert (room, name, error) == (large, "large", "")
    assert room_config.add_room(room, name)
    assert not room_config.add_room(large + 1, "too large")
    runtime_state.ROOM_IDS.clear()
    runtime_state.ROOM_ANCHORS.clear()
    room_config.load_rooms_config()
    assert room_config.get_room_ids() == [large]
    assert room_config.get_room_anchor_name(large) == "large"


def test_whale_upgrade_shortens_old_archive_once():
    client = whale_metrics._client
    room, month = 8899, "202503"
    keys = whale_metrics._keys(room, month)
    assert whale_metrics.record_whale_revenue(room, month, 1, 1000, "sale", "gift")
    stamp = int(time.time()) - 86400
    old_deadline = stamp + 30 * 86400
    client.hset(keys[3], "status", "archived")
    client.hset(keys[5], keys[2], old_deadline)
    for key in keys[:5]:
        client.expireat(key, old_deadline)
    for _ in range(2):
        assert not whale_metrics.begin_whale_archive(room, month)
        assert all(client.expiretime(key) == stamp + 3 * 86400 for key in keys[:5])


def test_bucket_raw_counters_can_receive_their_first_sender_batch_after_close():
    metrics = danmaku_metrics
    scope = metrics.Scope("bucket:556:0", metrics.tracking_start(), ranked=False)
    ended = int(time.time()) - 86400
    assert not metrics.expire_archived(scope.key, 1, ended, ranked=False)
    audience = metrics.record(scope, SenderBatch(Counter({10: 1}), "replayed"))
    assert audience.total == 1
    assert metrics.expire_archived(scope.key, 1, ended, ranked=False)
    assert metrics.users.expiretime(f"{metrics.PREFIX}:users:{scope.key}") == ended + 3 * 86400
