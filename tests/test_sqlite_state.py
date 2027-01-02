"""SQLite schema-2 persistence, fail-closed guards, trim throttling, and serialization."""
import asyncio
from contextlib import closing
import json
import os
import sqlite3
import stat

import pytest

from wuwaterm_telegram.channel_queue import ChannelTaskQueue
from wuwaterm_telegram.channel_reply_index import ChannelReplyIndex
from wuwaterm_telegram.settings import ChatSettings


NOW = 1800000000.0
MISSED_POST = {
    "at": "2026-12-13T18:00:00+00:00",
    "outcome": "rule",
    "reason": "no_text",
    "length": 0,
    "edit": False,
    "media": "photo",
}


@pytest.fixture
def seeded_db(tmp_path):
    path = tmp_path / "channel_queue.db"
    with closing(ChannelTaskQueue(storage_path=path, clock=lambda: NOW)) as queue:
        ChatSettings(queue).allow(-12)
        ChatSettings(queue).set_public(-12, True)
        index = ChannelReplyIndex(queue=queue, clock=lambda: NOW)
        index.remember_many(-12, 11, (41, 42), now=NOW, complete=False, expected_chunks=3)
        index.remember_observed_without_reply(-12, 13, now=NOW)
        assert queue.enqueue(
            chat_id=-12, message_id=11, chat_type="supergroup", plain="pending edit",
            html=None, is_edit=True, update_id=120, message_date_ts=NOW,
            length_limit=4096, reason="timeout", initial_delay_seconds=5.0,
        ) is not None
        assert queue.mark_delivery_unknown(
            -12, 12, reason="TimedOut", is_edit=True, update_id=119,
            message_date_ts=NOW, now=NOW,
        )
    return path


def test_failed_commit_keeps_delivery_gate_and_previous_chunks(seeded_db):
    queue = ChannelTaskQueue(storage_path=seeded_db, clock=lambda: NOW + 10)
    index = ChannelReplyIndex(queue=queue, clock=lambda: NOW + 10)
    task = queue.lease_due()
    assert queue.begin_delivery(
        chat_id=-12, message_id=11, is_edit=True, update_id=120,
        message_date_ts=NOW, lease_id=task.lease_id, expected_chunks=3,
    ).ok
    queue.write_state(lambda db: db.execute(
        "CREATE TRIGGER abort_settle BEFORE UPDATE ON channel_posts "
        "WHEN OLD.delivery_state='delivering' AND NEW.delivery_state IS NULL "
        "BEGIN SELECT RAISE(ABORT, 'injected'); END"
    ))
    with pytest.raises(OSError):
        index.remember_many(-12, 11, (41, 42, 43), delivery=(task.lease_id, 120))
    assert index.get_many(-12, 11) == (41, 42)
    assert queue.get(-12, 11).state == "delivering"
    queue.close()
    queue = ChannelTaskQueue(storage_path=seeded_db, clock=lambda: NOW + 11)
    assert queue.get_delivery_unknown(-12, 11).is_edit
    assert not asyncio.run(queue.process_once(lambda _: pytest.fail("uncertain edit replayed")))
    queue.close()


def test_default_does_not_write_queue_bodies_or_replace_disk_queue(seeded_db):
    queue = ChannelTaskQueue(storage_path=seeded_db, persist_tasks=False, clock=lambda: NOW)
    assert not queue.persistence_enabled()
    assert queue.enqueue(
        chat_id=-12, message_id=21, chat_type="supergroup", plain="memory-only",
        html=None, is_edit=False, update_id=123, message_date_ts=NOW,
        length_limit=4096, reason="timeout",
    )
    assert queue.get(-12, 21).plain == "memory-only"
    ChatSettings(queue).allow(-13)
    queue.close()
    assert b"memory-only" not in seeded_db.read_bytes()
    queue = ChannelTaskQueue(storage_path=seeded_db, clock=lambda: NOW)
    assert queue.get(-12, 21) is None
    assert queue.get(-12, 11).plain == "pending edit"
    assert queue.has_delivery_unknown(-12, 12)
    assert ChatSettings(queue).is_allowed(-13)
    queue.close()


def test_v1_schema_database_fails_closed_without_modifying_file(tmp_path):
    path = tmp_path / "channel_queue.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA user_version=1")
        db.execute("CREATE TABLE queue_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT")
        db.commit()
    if os.name == "posix":
        os.chmod(path, 0o600)
    before = path.read_bytes()

    with closing(ChannelTaskQueue(storage_path=path, clock=lambda: NOW)) as queue:
        assert queue.is_persistence_corrupt() is True
        assert queue.persistence_error() == "persistence_invalid_schema"
        assert queue.can_reset_corrupt_persistence() is True
        assert path.read_bytes() == before
        assert queue.reset_corrupt_persistence(backup=True) == (True, "reset")
        assert queue.is_persistence_corrupt() is False
        assert queue.read_state("PRAGMA user_version")[0][0] == 4


@pytest.mark.parametrize("sidecar_name,payload,expected_error", [
    ("channel_queue.db-wal", b"stale-wal-bytes", "persistence_corrupt_db"),
    ("channel_queue.bodies.db-wal", b"", "persistence_unexpected_wal"),
    ("channel_queue.bodies.db-wal", b"stale-wal-bytes", "persistence_unexpected_wal"),
    ("channel_queue.bodies.db-shm", b"stale-shm-bytes", "persistence_unexpected_wal"),
])
def test_corrupt_hot_wal_or_cold_wal_sidecar_fails_closed_and_reset_backs_up(
    seeded_db, sidecar_name, payload, expected_error
):
    sidecar = seeded_db.with_name(sidecar_name)
    sidecar.write_bytes(payload)
    before_db = seeded_db.read_bytes()

    with closing(ChannelTaskQueue(storage_path=seeded_db, clock=lambda: NOW)) as queue:
        assert queue.is_persistence_corrupt() is True
        assert queue.persistence_error() == expected_error
        assert seeded_db.read_bytes() == before_db
        assert sidecar.read_bytes() == payload
        assert queue.begin_delivery(
            chat_id=-12, message_id=99, is_edit=False, update_id=99,
            message_date_ts=NOW, source="direct",
        ).reason == "persistence_corrupt"

        assert queue.reset_corrupt_persistence(backup=True) == (True, "reset")
        assert queue.is_persistence_corrupt() is False
        backups = list(seeded_db.parent.glob("channel_queue*.corrupt.*.bak"))
        assert len(backups) == 3  # hot .db + cold .bodies.db + sidecar
        if os.name == "posix":
            for bak in backups:
                assert stat.S_IMODE(bak.stat().st_mode) == 0o600


def test_reply_index_trim_throttled_and_enforces_hard_cap(tmp_path):
    now = [NOW]
    path = tmp_path / "queue.db"
    with closing(ChannelTaskQueue(storage_path=path, clock=lambda: now[0])) as queue:
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: now[0], max_entries=100)
        statements: list[str] = []
        queue._conn.set_trace_callback(statements.append)

        # Ordinary writes below cap and within 60s / 64 writes skip _trim sweeps.
        for mid in range(1, 11):
            index.remember(-12, mid, 1000 + mid, now=now[0])
        assert not any("OFFSET ?" in s or "OFFSET 100" in s for s in statements)
        assert not any(s.startswith("DELETE FROM main.channel_posts") for s in statements)

        # Advancing >= 60s triggers a throttled trim.
        now[0] += 61.0
        index.remember(-12, 11, 1011, now=now[0])
        assert any(s.startswith("DELETE FROM main.channel_posts") for s in statements)

        # Reaching 64 writes within the same second also triggers a trim.
        statements.clear()
        for mid in range(12, 75):
            index.remember(-12, mid, 1000 + mid, now=now[0])
        assert not any(s.startswith("DELETE FROM main.channel_posts") for s in statements)
        index.remember(-12, 75, 1075, now=now[0])
        assert any(s.startswith("DELETE FROM main.channel_posts") for s in statements)

        # Hard capacity cap is still enforced immediately on overflow.
        small = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: now[0], max_entries=2)
        small.remember(-13, 1, 2001, now=now[0])
        small.remember(-13, 2, 2002, now=now[0])
        small.remember(-13, 3, 2003, now=now[0])
        assert small.entry_count(now=now[0]) == 2


def test_delete_extra_secure_delete_erases_large_body_on_begin_delivery(tmp_path):
    path = tmp_path / "secure_large.db"
    sentinel_plain = "SENTINEL_LARGE_PLAIN_ZERO_RESIDUAL_9911"
    sentinel_html = "SENTINEL_LARGE_HTML_ZERO_RESIDUAL_8822"
    plain = (sentinel_plain + " " + "X" * 100) * 40
    html = f"<b>{sentinel_html}</b>" + ("<i>" + "Y" * 100 + "</i>") * 40
    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW)) as queue:
        assert queue._conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
        assert queue._conn.execute("PRAGMA synchronous").fetchone()[0] == 2  # FULL
        assert queue._conn.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
        assert queue._read_conn is not None
        assert queue._read_conn.execute("PRAGMA query_only").fetchone()[0] == 1
        assert queue.body_storage_path is not None and not queue.body_storage_path.exists()

        task = queue.enqueue(
            chat_id=-12, message_id=50, chat_type="supergroup", plain=plain[:4096],
            html=html[:4096], is_edit=False, update_id=50, message_date_ts=NOW,
            length_limit=4096, reason="timeout", initial_delay_seconds=0.0,
        )
        assert task is not None
        assert queue._body_conn is not None
        assert queue._body_conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
        assert queue._body_conn.execute("PRAGMA synchronous").fetchone()[0] == 3  # EXTRA
        assert queue._body_conn.execute("PRAGMA secure_delete").fetchone()[0] == 1

        # Hot DB + WAL + SHM never receive plaintext even while task is queued.
        hot_bytes = b"".join(
            p.read_bytes() for p in (path, path.with_name(f"{path.name}-wal"), path.with_name(f"{path.name}-shm")) if p.exists()
        )
        assert sentinel_plain.encode() not in hot_bytes
        assert sentinel_html.encode() not in hot_bytes

        leased = queue.lease_due(now=NOW)
        assert leased is not None
        assert queue.begin_delivery(
            chat_id=-12, message_id=50, is_edit=False, update_id=50,
            message_date_ts=NOW, expected_chunks=1, lease_id=leased.lease_id,
            source="queue", now=NOW,
        ).ok
        body_path = queue.body_storage_path
        for suffix in ("-journal", "-wal", "-shm"):
            assert not body_path.with_name(f"{body_path.name}{suffix}").exists()
        raw = body_path.read_bytes() + b"".join(
            p.read_bytes() for p in (path, path.with_name(f"{path.name}-wal"), path.with_name(f"{path.name}-shm")) if p.exists()
        )
        assert sentinel_plain.encode() not in raw
        assert sentinel_html.encode() not in raw


def test_empty_lease_does_not_compete_with_writer(tmp_path):
    path = tmp_path / "queue.db"
    with closing(ChannelTaskQueue(storage_path=path)) as queue, closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        queue._conn.execute("PRAGMA busy_timeout=0")
        statements = []
        queue._conn.set_trace_callback(statements.append)
        assert queue.lease_due() is None
        assert "BEGIN IMMEDIATE" not in statements


def test_idle_lease_skips_writer_and_rechecks_after_competing_claim(seeded_db, monkeypatch):
    with closing(ChannelTaskQueue(storage_path=seeded_db, clock=lambda: NOW)) as queue, closing(
        ChannelTaskQueue(storage_path=seeded_db, clock=lambda: NOW)
    ) as other:
        statements = []
        queue._conn.set_trace_callback(statements.append)
        assert queue.lease_due() is None  # retry deadline has not arrived
        assert "BEGIN IMMEDIATE" not in statements
        needs_write = queue._needs_write

        def claim_after_read(query, params):
            assert needs_write(query, params)
            assert other.lease_due(now=NOW + 5).message_id == 11
            return True

        monkeypatch.setattr(queue, "_needs_write", claim_after_read)
        assert queue.lease_due(now=NOW + 5) is None
        assert queue.get(-12, 11).attempts == 1


def test_channel_timestamps_share_diagnostic_writes_and_flush_on_shutdown(tmp_path):
    from types import SimpleNamespace
    from wuwaterm_telegram.bot import CHANNEL_QUEUE_KEY, CHANNEL_REPLY_INDEX_KEY, _close_backend_on_shutdown

    path = tmp_path / "queue.db"
    queue = ChannelTaskQueue(storage_path=path)
    index = ChannelReplyIndex(queue=queue)
    statements = []
    queue._conn.set_trace_callback(statements.append)
    for second in range(10):
        index.note_channel_update(f"2026-12-13T18:00:0{second}+00:00")
    assert statements.count("BEGIN IMMEDIATE") == 0
    # Missed-post diagnostics are debounced rather than forcing an extra fsync per post.
    asyncio.run(index.note_missed_post(1, MISSED_POST))
    assert statements.count("BEGIN IMMEDIATE") == 0
    assert index.missed_posts() == [MISSED_POST]
    asyncio.run(index.flush_diagnostics())
    assert statements.count("BEGIN IMMEDIATE") == 1
    trail = json.loads(queue.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'")[0][0])
    assert trail == {"last_channel_update": index.last_channel_update, "missed_posts": [MISSED_POST]}
    asyncio.run(index.forget_missed_posts(1))
    assert statements.count("BEGIN IMMEDIATE") == 1
    asyncio.run(index.flush_diagnostics())
    assert statements.count("BEGIN IMMEDIATE") == 2
    index.note_channel_update("2026-12-13T18:00:10+00:00")
    app = SimpleNamespace(bot_data={CHANNEL_QUEUE_KEY: queue, CHANNEL_REPLY_INDEX_KEY: index})
    asyncio.run(_close_backend_on_shutdown(app))
    assert statements.count("BEGIN IMMEDIATE") == 3
    with closing(ChannelTaskQueue(storage_path=path)) as reopened:
        restored = ChannelReplyIndex(queue=reopened)
        assert restored.last_channel_update == index.last_channel_update
        assert restored.missed_posts() == []


def test_stop_does_not_detach_direct_reply_from_loop(tmp_path, monkeypatch):
    import threading

    async def run(queue):
        index = ChannelReplyIndex(queue=queue)
        index.begin_edit(-12, 11)
        index._last_trim_at = None  # force trim path on remember() to exercise on_loop(_retain_edits)
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), threading.Event()
        owners = []
        monkeypatch.setattr(index, "_retain_edits", lambda _: owners.append(threading.get_ident()))

        def save():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(3)
            index.remember(-12, 11, 41)

        stop = asyncio.create_task(queue.stop())
        await asyncio.sleep(0)
        reply = asyncio.create_task(queue.run(save))
        try:
            await asyncio.wait_for(started.wait(), 3)
            await stop
        finally:
            release.set()
        await reply
        assert owners == [threading.get_ident()]

    with closing(ChannelTaskQueue(storage_path=tmp_path / "queue.db")) as queue:
        asyncio.run(run(queue))


def test_close_drains_submitted_work_and_is_repeatable(tmp_path):
    import threading

    async def run(queue):
        loop = asyncio.get_running_loop()
        started, release = asyncio.Event(), threading.Event()

        def save():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(3)
            ChatSettings(queue).allow(-12)

        write = asyncio.create_task(queue.run(save))
        await asyncio.wait_for(started.wait(), 3)
        close = asyncio.create_task(asyncio.to_thread(queue.close))
        await asyncio.sleep(0.02)
        release.set()
        await asyncio.gather(close, write)
        await queue.run(queue.close)
        assert queue._conn is None

    path = tmp_path / "queue.db"
    asyncio.run(run(ChannelTaskQueue(storage_path=path)))
    with closing(ChannelTaskQueue(storage_path=path)) as reopened:
        assert ChatSettings(reopened).is_allowed(-12)
        asyncio.run(reopened.run(reopened.close))
        asyncio.run(reopened.run(reopened.close))


@pytest.mark.parametrize("filename", ["channel_queue.json", "chat_settings.json", "channel_replies.json"])
def test_legacy_state_requires_migration_before_creating_database(tmp_path, filename):
    legacy = tmp_path / filename
    legacy.write_text("{}")
    db = tmp_path / "channel_queue.db"
    with pytest.raises(RuntimeError, match=r"v0\.21\.0"):
        ChannelTaskQueue(storage_path=db)
    assert not db.exists()
    assert legacy.read_text() == "{}"


@pytest.mark.parametrize("suffix", ["-wal", "-shm"])
def test_symlink_checks_and_archives_sidecars_at_database_target(tmp_path, suffix):
    target = tmp_path / "target.db"
    with closing(ChannelTaskQueue(storage_path=target, clock=lambda: NOW)) as seed:
        assert seed.enqueue(
            chat_id=-12, message_id=1, chat_type="supergroup", plain="BODY",
            html=None, is_edit=False, update_id=1, message_date_ts=NOW,
            length_limit=4096, reason="timeout",
        ) is not None
    link = tmp_path / "channel_queue.db"
    link.symlink_to(target)
    sidecar = tmp_path / f"target.bodies.db{suffix}"
    sidecar.write_bytes(b"unexpected")
    with closing(ChannelTaskQueue(storage_path=link)) as queue:
        assert queue.persistence_error() == "persistence_unexpected_wal"
        assert sidecar.read_bytes() == b"unexpected"
        assert queue.reset_corrupt_persistence() == (True, "reset")
        assert link.is_symlink() and target.exists()
        assert next(tmp_path.glob(f"target.bodies.db{suffix}.corrupt.*.bak")).read_bytes() == b"unexpected"


@pytest.mark.parametrize("observed", [False, True])
def test_reply_capacity_tracks_external_commits(tmp_path, observed):
    path = tmp_path / "queue.db"
    with closing(ChannelTaskQueue(storage_path=path)) as a, closing(ChannelTaskQueue(storage_path=path)) as b:
        first, second = (ChannelReplyIndex(ttl_seconds=60, queue=q, max_entries=2) for q in (a, b))
        for mid, index in enumerate((first, second, first), 1):
            if observed:
                index.remember_observed_without_reply(-12, mid)
            else:
                index.remember(-12, mid, 100 + mid)
        assert [row[0] for row in a.read_state("SELECT message_id FROM main.channel_posts WHERE reply_expires_at IS NOT NULL ORDER BY message_id")] == [2, 3]


def test_v2_schema_migrates_losslessly_and_idempotently_to_v3(tmp_path):
    from wuwaterm_telegram.channel_queue import _V2_SCHEMA_SQL

    path = tmp_path / "channel_queue.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript(_V2_SCHEMA_SQL)
        db.execute("PRAGMA user_version=2")
        db.execute("INSERT INTO chat_settings VALUES (-12, 1, 1)")
        db.execute(
            "INSERT INTO queue_meta VALUES ('diagnostics', ?)",
            (json.dumps({"last_channel_update": "2026-12-13T18:00:00+00:00", "missed_posts": [MISSED_POST]}),),
        )
        # Complete reply, partial reply, and observed-without-reply sentinel.
        db.execute("INSERT INTO reply_index VALUES (-12, 100, ?, '[9001]', NULL)", (NOW + 3600,))
        db.execute("INSERT INTO reply_index VALUES (-12, 101, ?, '[9002]', 2)", (NOW + 3600,))
        db.execute("INSERT INTO reply_index VALUES (-12, 102, ?, NULL, NULL)", (NOW + 3600,))
        # Active pending task + active translating task with newer buffered supersede + delivering task.
        db.execute(
            "INSERT INTO queue_tasks VALUES (-12, 200, 'active', 't-200', 'supergroup', 'PENDING_V2_BODY', '<b>PENDING_V2_BODY</b>', "
            "0, 20, ?, 4096, 'pending', 1, ?, ?, ?, ?, 'timeout', NULL)",
            (NOW, NOW, NOW, NOW + 10, NOW + 3600),
        )
        db.execute(
            "INSERT INTO queue_tasks VALUES (-12, 201, 'active', 't-201a', 'supergroup', 'OLD_V2_BODY', NULL, "
            "0, 21, ?, 4096, 'translating', 1, ?, ?, ?, ?, 'timeout', 7)",
            (NOW, NOW, NOW, NOW, NOW + 3600),
        )
        db.execute(
            "INSERT INTO queue_tasks VALUES (-12, 201, 'supersede', 't-201b', 'supergroup', 'NEWER_V2_EDIT', NULL, "
            "1, 22, ?, 4096, 'pending', 0, ?, ?, ?, ?, 'edit', NULL)",
            (NOW, NOW + 1, NOW + 1, NOW + 1, NOW + 3600),
        )
        # Existing delivery_unknown (overlapping an existing reply mapping) and an in-flight delivering record.
        db.execute("INSERT INTO reply_index VALUES (-12, 300, ?, '[9300]', NULL)", (NOW + 3600,))
        db.execute(
            "INSERT INTO delivery_records VALUES (-12, 300, 'delivery_unknown', 1, 30, ?, ?, ?, ?, 'TimedOut', 2, NULL, 'direct', 'supergroup', 4096)",
            (NOW, NOW, NOW, NOW + 3600),
        )
        db.execute(
            "INSERT INTO delivery_records VALUES (-12, 301, 'delivering', 0, 31, ?, ?, ?, ?, 'delivering', 1, 9, 'queue', 'supergroup', 4096)",
            (NOW, NOW, NOW, NOW + 3600),
        )
        db.execute(
            "INSERT INTO queue_tasks VALUES (-12, 301, 'active', 't-301', 'supergroup', '', NULL, "
            "0, 31, ?, 4096, 'delivering', 1, ?, ?, ?, ?, 'timeout', 9)",
            (NOW, NOW, NOW, NOW, NOW + 3600),
        )
        db.commit()
    if os.name == "posix":
        os.chmod(path, 0o600)

    # First open migrates v2 -> v3 -> v4 atomically, scrubs historical plaintext, and runs crash recovery.
    with closing(ChannelTaskQueue(storage_path=path, post_max_age_seconds=86400.0, clock=lambda: NOW + 5)) as queue:
        assert not queue.is_persistence_corrupt()
        assert queue.read_state("PRAGMA user_version")[0][0] == 4
        assert queue.read_state("PRAGMA journal_mode")[0][0] == "wal"
        tables = {r[0] for r in queue.read_state("SELECT name FROM sqlite_schema WHERE type='table'")}
        assert tables == {"channel_posts", "queue_meta", "chat_settings"}
        settings = ChatSettings(queue)
        assert settings.is_allowed(-12) and settings.is_public(-12)
        index = ChannelReplyIndex(queue=queue, clock=lambda: NOW + 5)
        assert index.get_many(-12, 100) == (9001,)
        assert index.get_many(-12, 101) == (9002,) and index.is_partial_delivery(-12, 101)
        assert index.was_observed_without_reply(-12, 102)
        assert index.last_channel_update == "2026-12-13T18:00:00+00:00"
        assert index.missed_posts() == [MISSED_POST]
        t200 = queue.get(-12, 200)
        assert t200 is not None and t200.plain == "PENDING_V2_BODY" and t200.html == "<b>PENDING_V2_BODY</b>"
        t201 = queue.get(-12, 201)
        assert t201 is not None and t201.plain == "NEWER_V2_EDIT" and t201.is_edit and t201.update_id == 22
        u300 = queue.get_delivery_unknown(-12, 300)
        assert u300 is not None and u300.reason == "TimedOut" and u300.is_edit and u300.expected_chunks == 2
        assert index.get_many(-12, 300) == (9300,)
        u301 = queue.get_delivery_unknown(-12, 301)
        assert u301 is not None and u301.reason == "crash_during_delivery"
        assert queue.get(-12, 301) is None

    # Hot DB has ZERO historical or active plaintext after VACUUM + WAL switch; old superseded body is zeroed in cold DB.
    hot_raw = path.read_bytes()
    for token in (b"PENDING_V2_BODY", b"OLD_V2_BODY", b"NEWER_V2_EDIT"):
        assert token not in hot_raw
    body_path = path.with_name(f"{path.stem}.bodies.db")
    assert body_path.exists()
    assert b"OLD_V2_BODY" not in body_path.read_bytes()

    # Reopening is idempotent and preserves all migrated records.
    with closing(ChannelTaskQueue(storage_path=path, post_max_age_seconds=86400.0, clock=lambda: NOW + 6)) as reopened:
        assert not reopened.is_persistence_corrupt()
        assert reopened.read_state("PRAGMA user_version")[0][0] == 4
        assert reopened.get(-12, 200).plain == "PENDING_V2_BODY"
        assert reopened.get(-12, 201).plain == "NEWER_V2_EDIT"
        assert reopened.has_delivery_unknown(-12, 300) and reopened.has_delivery_unknown(-12, 301)
        assert ChannelReplyIndex(queue=reopened, clock=lambda: NOW + 6).get_many(-12, 100) == (9001,)


def test_malformed_v2_schema_fails_closed_without_modifying_file(tmp_path):
    path = tmp_path / "channel_queue.db"
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA user_version=2")
        db.execute("CREATE TABLE queue_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT")
        db.commit()
    if os.name == "posix":
        os.chmod(path, 0o600)
    before = path.read_bytes()
    with closing(ChannelTaskQueue(storage_path=path, clock=lambda: NOW)) as queue:
        assert queue.is_persistence_corrupt() is True
        assert queue.persistence_error() == "persistence_invalid_schema"
        assert path.read_bytes() == before


def test_supersede_promotion_wipes_old_handle_and_preserves_promoted_handle(tmp_path):
    from wuwaterm_telegram.channel_queue import ChannelTaskState

    now = [NOW]
    queue = ChannelTaskQueue(storage_path=tmp_path / "queue.db", clock=lambda: now[0])
    try:
        t1 = queue.enqueue(
            chat_id=-12, message_id=401, chat_type="supergroup",
            plain="BODY1", html="<b>BODY1</b>", is_edit=False, update_id=1,
            message_date_ts=NOW, length_limit=4096, reason="timeout", initial_delay_seconds=0.0,
        )
        assert t1 is not None
        leased = queue.lease_due(now=now[0])
        assert leased is t1
        t2 = queue.enqueue(
            chat_id=-12, message_id=401, chat_type="supergroup",
            plain="BODY2", html="<b>BODY2</b>", is_edit=True, update_id=2,
            message_date_ts=NOW, length_limit=4096, reason="edit", initial_delay_seconds=0.0,
        )
        assert t2 is not None and t2 is not t1

        queue.complete(-12, 401, now=now[0] + 1, lease_id=t1.lease_id)

        assert t1.state == ChannelTaskState.COMPLETED
        assert t1.plain == "" and t1.html is None
        assert t2.state == ChannelTaskState.PENDING
        assert t2.plain == "BODY2" and t2.html == "<b>BODY2</b>"
        assert queue.get(-12, 401) is t2
        assert queue.get_buffered_supersede(-12, 401) is None
    finally:
        queue.close()
    assert t1.plain == "" and t1.html is None


def test_confirm_reply_rollback_keeps_handles_and_undo_delivery_preserves_body1(tmp_path):
    from wuwaterm_telegram.channel_queue import ChannelTaskState

    now = [NOW]
    with closing(ChannelTaskQueue(storage_path=tmp_path / "queue.db", clock=lambda: now[0])) as queue:
        t1 = queue.enqueue(
            chat_id=-12, message_id=402, chat_type="supergroup",
            plain="BODY1", html="<b>BODY1</b>", is_edit=False, update_id=1,
            message_date_ts=NOW, length_limit=4096, reason="timeout", initial_delay_seconds=0.0,
        )
        assert t1 is not None
        leased = queue.lease_due(now=now[0])
        assert leased is t1
        t2 = queue.enqueue(
            chat_id=-12, message_id=402, chat_type="supergroup",
            plain="BODY2", html="<b>BODY2</b>", is_edit=True, update_id=2,
            message_date_ts=NOW, length_limit=4096, reason="edit", initial_delay_seconds=0.0,
        )
        assert t2 is not None
        start = queue.begin_delivery(
            chat_id=-12, message_id=402, is_edit=False, update_id=1,
            message_date_ts=NOW, expected_chunks=1, lease_id=t1.lease_id, source="queue", now=now[0],
        )
        assert start.ok

        def boom(_conn):
            raise sqlite3.OperationalError("simulated failure after save")

        with pytest.raises(OSError):
            queue.confirm_reply(
                -12, 402, t1.lease_id, 1,
                reply_data=("[9402]", None, NOW + 3600), after_save=boom,
            )

        assert t1.plain == "BODY1" and t2.plain == "BODY2"
        assert t2.state == ChannelTaskState.PENDING

        queue.undo_delivery(start)

        active = queue.get(-12, 402)
        sup = queue.get_buffered_supersede(-12, 402)
        assert active is t1 and active.update_id == 1 and active.plain == "BODY1" and active.html == "<b>BODY1</b>"
        assert active.state == ChannelTaskState.TRANSLATING
        assert sup is t2 and sup.update_id == 2 and sup.plain == "BODY2"


def test_orphan_supersede_promoted_when_active_absent(tmp_path):
    from wuwaterm_telegram.channel_queue import ChannelTaskState

    now = [NOW]
    with closing(ChannelTaskQueue(storage_path=tmp_path / "queue.db", ttl_seconds=60.0, clock=lambda: now[0])) as queue:
        # Path 1: active expires during prune_expired while newer supersede survives.
        t1 = queue.enqueue(
            chat_id=-12, message_id=403, chat_type="supergroup",
            plain="BODY1", html=None, is_edit=False, update_id=1,
            message_date_ts=None, length_limit=4096, reason="timeout", initial_delay_seconds=0.0,
        )
        assert t1 is not None
        assert queue.lease_due(now=now[0]) is t1
        now[0] += 30.0
        t2 = queue.enqueue(
            chat_id=-12, message_id=403, chat_type="supergroup",
            plain="BODY2", html=None, is_edit=True, update_id=2,
            message_date_ts=None, length_limit=4096, reason="edit", initial_delay_seconds=0.0,
        )
        assert t2 is not None
        now[0] += 35.0  # t1 expired (NOW+60), t2 still live (NOW+90)
        assert queue.prune_expired(now=now[0]) == 1
        assert t1.state == ChannelTaskState.EXPIRED and t1.plain == ""
        assert t2.state == ChannelTaskState.PENDING and t2.plain == "BODY2"
        assert queue.get(-12, 403) is t2
        assert queue.get_buffered_supersede(-12, 403) is None
        leased_t2 = queue.lease_due(now=now[0])
        assert leased_t2 is t2
        queue.complete(-12, 403, now=now[0], lease_id=t2.lease_id)

        # Path 2: direct confirm_reply with active=None and buffered supersede promotes supersede cleanly.
        t3 = queue.enqueue(
            chat_id=-12, message_id=404, chat_type="supergroup",
            plain="OLD3", html=None, is_edit=False, update_id=10,
            message_date_ts=None, length_limit=4096, reason="timeout", initial_delay_seconds=0.0,
        )
        assert t3 is not None and queue.lease_due(now=now[0]) is t3
        t4 = queue.enqueue(
            chat_id=-12, message_id=404, chat_type="supergroup",
            plain="NEW4", html=None, is_edit=True, update_id=11,
            message_date_ts=None, length_limit=4096, reason="edit", initial_delay_seconds=0.0,
        )
        assert t4 is not None
        # Clear active task slot while keeping buffered supersede + direct delivering record.
        queue._conn.execute(
            "UPDATE main.channel_posts SET task_state=NULL, "
            "task_meta=NULL, task_created_at=NULL, task_next_attempt_at=NULL, task_expires_at=NULL "
            "WHERE chat_id=-12 AND message_id=404"
        )
        start = queue.begin_delivery(
            chat_id=-12, message_id=404, is_edit=False, update_id=10,
            message_date_ts=None, expected_chunks=1, lease_id=None, source="direct", now=now[0],
        )
        assert start.ok
        queue.confirm_reply(-12, 404, None, 10, reply_data=("[9404]", None, now[0] + 3600))
        assert t4.state == ChannelTaskState.PENDING and t4.plain == "NEW4"
        assert queue.get(-12, 404) is t4
        assert queue.get_buffered_supersede(-12, 404) is None


@pytest.mark.parametrize("version", [2, 3])
def test_missing_check_constraint_and_invalid_chat_settings_fail_closed(tmp_path, version):
    from wuwaterm_telegram.channel_queue import _SCHEMA_V3_SQL, _V2_SCHEMA_SQL

    path = tmp_path / f"bad_check_v{version}.db"
    base_sql = _V2_SCHEMA_SQL if version == 2 else _SCHEMA_V3_SQL
    stripped_sql = base_sql.replace("CHECK(allowed IN (0,1))", "")
    assert stripped_sql != base_sql
    with closing(sqlite3.connect(path)) as db:
        db.executescript(stripped_sql)
        db.execute(f"PRAGMA user_version={version}")
        db.execute("INSERT INTO chat_settings VALUES (1, 0, 2)")
        db.commit()
    if os.name == "posix":
        os.chmod(path, 0o600)
    before = path.read_bytes()
    with closing(ChannelTaskQueue(storage_path=path, clock=lambda: NOW)) as queue:
        assert queue.is_persistence_corrupt() is True
        assert queue.persistence_error() == "persistence_invalid_schema"
        assert ChatSettings(queue).is_allowed(1) is False
        assert path.read_bytes() == before


def test_v2_with_conflicting_channel_posts_table_fails_closed_without_modifying_file(tmp_path):
    from wuwaterm_telegram.channel_queue import _V2_SCHEMA_SQL

    path = tmp_path / "conflict_v2.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript(_V2_SCHEMA_SQL)
        db.execute("CREATE TABLE channel_posts (id INTEGER PRIMARY KEY) STRICT")
        db.execute("INSERT INTO reply_index VALUES (-12, 500, ?, '[9500]', NULL)", (NOW + 3600,))
        db.execute("PRAGMA user_version=2")
        db.commit()
    if os.name == "posix":
        os.chmod(path, 0o600)
    before = path.read_bytes()
    with closing(ChannelTaskQueue(storage_path=path, clock=lambda: NOW)) as queue:
        assert queue.is_persistence_corrupt() is True
        assert queue.persistence_error() == "persistence_invalid_schema"
        assert path.read_bytes() == before
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA user_version").fetchone()[0] == 2
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
        assert {"reply_index", "delivery_records", "queue_tasks", "channel_posts"} <= tables


def test_run_read_bypasses_write_queue_and_sees_external_revocation(tmp_path):
    async def exercise() -> None:
        path = tmp_path / "channel_queue.db"
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW)
        external = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW)
        settings = ChatSettings(queue)
        ext_settings = ChatSettings(external)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: NOW)
        try:
            assert await settings.change(-12, "allowed", True)
            assert await settings.change(-12, "public", True)
            assert await settings.allowed(-12) is True

            # Saturate the single write worker while concurrently issuing reads.
            read_results: list[bool] = []
            stop = asyncio.Event()

            async def reader() -> None:
                while not stop.is_set():
                    read_results.append(await settings.allowed(-12))
                    snap = await queue.run_read(queue.inspect_post, -12, 999, now=NOW, check_allowed=settings.is_allowed)
                    assert snap.allowed is True
                    await asyncio.sleep(0.002)

            async def write_post(mid: int) -> None:
                st = await queue.run(
                    queue.begin_delivery,
                    chat_id=-12, message_id=mid, is_edit=False, update_id=mid,
                    message_date_ts=NOW, expected_chunks=1, now=NOW,
                    check_allowed=lambda: settings.is_allowed(-12),
                )
                assert st.ok
                await queue.run(
                    index.remember_many,
                    -12, mid, (1000 + mid,), now=NOW, complete=True, expected_chunks=1, delivery=(None, mid),
                )

            reader_task = asyncio.create_task(reader())
            await asyncio.gather(*(write_post(mid) for mid in range(1, 16)))
            stop.set()
            await reader_task
            assert read_results and all(read_results)

            # External revocation invalidates warm cache immediately on run_read.
            assert ext_settings.disallow(-12) is True
            assert await settings.allowed(-12) is False
            snap = await queue.run_read(queue.inspect_post, -12, 999, now=NOW, check_allowed=settings.is_allowed)
            assert snap.allowed is False
        finally:
            queue.close()
            external.close()

    asyncio.run(exercise())


def test_run_read_sees_temp_table_when_persist_tasks_false_and_handles_concurrent_close(tmp_path):
    async def exercise() -> None:
        path = tmp_path / "channel_queue.db"
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=False, clock=lambda: NOW)
        settings = ChatSettings(queue)
        try:
            assert await settings.change(-12, "allowed", True)
            assert await queue.run(
                queue.mark_delivery_unknown,
                -12, 77, reason="TimedOut", is_edit=False, update_id=77, message_date_ts=NOW, now=NOW,
            )
            snap = await queue.run_read(queue.inspect_post, -12, 77, now=NOW, check_allowed=settings.is_allowed)
            assert snap.allowed is True
            assert snap.delivery_unknown is not None and snap.delivery_unknown.reason == "TimedOut"

            # Concurrent reads racing with close() must never raise sqlite3.ProgrammingError.
            reads = [asyncio.create_task(settings.allowed(-12)) for _ in range(8)]
            close_task = asyncio.create_task(asyncio.to_thread(queue.close))
            results = await asyncio.gather(*reads, close_task)
            assert all(isinstance(r, bool) for r in results[:-1])
        finally:
            queue.close()

    asyncio.run(exercise())


def test_run_read_burst_does_not_starve_default_executor(tmp_path):
    import threading
    import time

    async def exercise() -> None:
        path = tmp_path / "channel_queue.db"
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW)
        settings = ChatSettings(queue)
        try:
            assert await settings.change(-12, "allowed", True)
            loop = asyncio.get_running_loop()
            write_entered = asyncio.Event()
            release_write = threading.Event()

            def slow_write() -> None:
                loop.call_soon_threadsafe(write_entered.set)
                assert release_write.wait(5)

            write_task = asyncio.create_task(queue.run(slow_write))
            await asyncio.wait_for(write_entered.wait(), 3)

            # Submit 50 concurrent reads while the active write holds _conn_lock for ~150ms.
            read_tasks = [asyncio.create_task(settings.allowed(-12)) for _ in range(50)]
            await asyncio.sleep(0.02)

            # Default executor (asyncio.to_thread / DNS) must stay completely unblocked.
            t0 = time.perf_counter()
            assert await asyncio.wait_for(asyncio.to_thread(lambda: 1), timeout=0.1) == 1
            assert time.perf_counter() - t0 < 0.08

            await asyncio.sleep(0.13)
            release_write.set()
            await write_task
            assert all(await asyncio.gather(*read_tasks))
        finally:
            queue.close()

    asyncio.run(exercise())


def test_run_read_completes_ahead_of_queued_writes(tmp_path):
    import threading
    import time

    async def exercise() -> None:
        path = tmp_path / "channel_queue.db"
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW)
        settings = ChatSettings(queue)
        try:
            assert await settings.change(-12, "allowed", True)
            loop = asyncio.get_running_loop()
            first_started = asyncio.Event()
            release_first = threading.Event()
            order: list[str] = []
            threads: dict[str, int] = {}

            def first_write() -> None:
                threads["write"] = threading.get_ident()
                loop.call_soon_threadsafe(first_started.set)
                assert release_first.wait(5)
                order.append("w1")

            def queued_write(name: str) -> None:
                time.sleep(0.04)
                order.append(name)

            def tracked_read() -> bool:
                threads["read"] = threading.get_ident()
                res = settings.is_allowed(-12)
                order.append("read")
                return res

            w1 = asyncio.create_task(queue.run(first_write))
            await asyncio.wait_for(first_started.wait(), 3)

            # Queue 5 writes behind w1 on _db_worker, then submit a read via run_read.
            queued = [asyncio.create_task(queue.run(queued_write, f"w{i}")) for i in range(2, 7)]
            await asyncio.sleep(0.01)
            read_task = asyncio.create_task(queue.run_read(tracked_read))
            await asyncio.sleep(0.01)

            release_first.set()
            assert await asyncio.wait_for(read_task, timeout=0.15) is True
            # At least the tail queued writes must still be pending when run_read completes.
            assert not queued[-1].done()
            await asyncio.gather(w1, *queued)
            assert threads["read"] != threads["write"]
            assert order.index("read") < order.index("w6")
        finally:
            queue.close()

    asyncio.run(exercise())


def _explain_details(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> list[str]:
    return [str(r[-1]) for r in conn.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]


def _has_full_table_scan(conn: sqlite3.Connection, sql: str) -> bool:
    s = sql.strip()
    if not s.upper().startswith(("SELECT ", "DELETE ", "UPDATE ")):
        return False
    return any(
        "SCAN " in detail and "channel_posts" in detail and "USING INDEX" not in detail and "USING COVERING INDEX" not in detail
        for detail in _explain_details(conn, s)
    )


def test_delivery_count_uses_delivery_partial_index_on_fresh_legacy_v3_and_temp(tmp_path):
    from wuwaterm_telegram.channel_queue import _SCHEMA_V3_SQL

    def assert_indexed(queue: ChannelTaskQueue) -> None:
        conn = queue._conn
        assert conn is not None
        wt = queue._wt
        queries = (
            (f"SELECT COUNT(*) FROM {wt} WHERE delivery_state IS NOT NULL", ()),
            (
                f"SELECT COUNT(*) FROM {wt} WHERE delivery_state IS NOT NULL "
                "AND (delivery_state='delivering' OR delivery_expires_at>?)",
                (NOW,),
            ),
            (f"SELECT * FROM {wt} WHERE delivery_state IS NOT NULL", ()),
        )
        for sql, params in queries:
            details = _explain_details(conn, sql, params)
            assert any("idx_channel_posts_delivery" in d for d in details), details
            assert not any(
                "SCAN " in d and "channel_posts" in d and "USING INDEX" not in d and "USING COVERING INDEX" not in d
                for d in details
            ), details

    # 1. Fresh v3 database with persist_tasks=True.
    fresh = tmp_path / "fresh.db"
    with closing(ChannelTaskQueue(storage_path=fresh, persist_tasks=True, clock=lambda: NOW)) as queue:
        assert_indexed(queue)

    # 2. Pre-existing v3 database created without idx_channel_posts_delivery migrates cleanly to v4 with the index.
    legacy_v3 = tmp_path / "legacy_v3.db"
    ddl_without_delivery_idx = "\n".join(
        line for line in _SCHEMA_V3_SQL.splitlines() if "idx_channel_posts_delivery" not in line
    )
    assert "idx_channel_posts_delivery" not in ddl_without_delivery_idx
    with closing(sqlite3.connect(legacy_v3)) as db:
        db.executescript(ddl_without_delivery_idx)
        db.execute("PRAGMA user_version=3")
        db.commit()
    if os.name == "posix":
        os.chmod(legacy_v3, 0o600)
    with closing(ChannelTaskQueue(storage_path=legacy_v3, persist_tasks=True, clock=lambda: NOW)) as queue:
        assert not queue.is_persistence_corrupt()
        assert queue.read_state("PRAGMA user_version")[0][0] == 4
        assert_indexed(queue)

    # Reopening an already-indexed v4 database performs zero DDL writes.
    with closing(ChannelTaskQueue(storage_path=legacy_v3, persist_tasks=True, clock=lambda: NOW)) as reopened:
        assert not reopened.is_persistence_corrupt()
        assert_indexed(reopened)

    # 3. persist_tasks=False uses temp.idx_channel_posts_delivery on temp.channel_posts.
    temp_db = tmp_path / "temp_mode.db"
    with closing(ChannelTaskQueue(storage_path=temp_db, persist_tasks=False, clock=lambda: NOW)) as queue:
        assert queue._wt == "temp.channel_posts"
        assert_indexed(queue)


def test_empty_queue_direct_post_sql_budget_zero_scans_and_zero_wakeups(tmp_path):
    async def exercise() -> None:
        path = tmp_path / "direct_hotpath.db"
        now = NOW
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: now)
        settings = ChatSettings(queue)
        settings.allow(-12)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: now)
        try:
            settings.is_allowed(-12)
            for mid in range(1, 31):
                index.remember(-12, mid, 10000 + mid, now=now)
            # Trigger edit tracking state so remember_many() would previously scan all reply rows.
            token = index.begin_edit(-12, 1, update_id=1)
            assert index.is_latest_edit(-12, 1, token)

            lease_calls = prune_calls = 0
            orig_lease, orig_prune = queue.lease_due, queue.prune_expired

            def counted_lease(*args, **kwargs):
                nonlocal lease_calls
                lease_calls += 1
                return orig_lease(*args, **kwargs)

            def counted_prune(*args, **kwargs):
                nonlocal prune_calls
                prune_calls += 1
                return orig_prune(*args, **kwargs)

            queue.lease_due = counted_lease  # type: ignore[method-assign]
            queue.prune_expired = counted_prune  # type: ignore[method-assign]
            queue.start(lambda _: asyncio.sleep(0))
            await asyncio.sleep(0.05)

            lease_before, prune_before = lease_calls, prune_calls
            statements: list[str] = []
            queue._conn.set_trace_callback(statements.append)
            assert queue._read_conn is not None
            queue._read_conn.set_trace_callback(statements.append)
            snap = await queue.run_read(queue.inspect_post, -12, 999, now=now, check_allowed=settings.is_allowed)
            assert snap.allowed is True
            start = await queue.run(
                queue.begin_delivery,
                chat_id=-12, message_id=999, is_edit=False, update_id=999,
                message_date_ts=now, expected_chunks=1, now=now,
                check_allowed=lambda: settings.is_allowed(-12),
            )
            assert start.ok
            await asyncio.sleep(0.02)
            await queue.run(
                index.remember_many,
                -12, 999, (20999,), now=now, complete=True, expected_chunks=1, delivery=(None, 999),
            )
            await asyncio.sleep(0.02)
            queue._conn.set_trace_callback(None)
            queue._read_conn.set_trace_callback(None)
            assert queue.body_storage_path is not None and not queue.body_storage_path.exists()

            non_tx = [s for s in statements if not s.strip().upper().startswith(("BEGIN", "COMMIT", "ROLLBACK", "PRAGMA"))]
            assert len(non_tx) <= 8, non_tx
            assert not any(_has_full_table_scan(queue._conn, sql) for sql in non_tx), non_tx
            assert not any("WHERE reply_ids IS NOT NULL" in sql for sql in non_tx), non_tx
            assert lease_calls == lease_before
            assert prune_calls == prune_before

            # forget() still cleans up per-post edit state without scanning all reply rows.
            statements.clear()
            queue._conn.set_trace_callback(statements.append)
            index.forget(-12, 1)
            queue._conn.set_trace_callback(None)
            assert not index.is_latest_edit(-12, 1, token)
            assert not any("WHERE reply_ids IS NOT NULL" in sql for sql in statements)
        finally:
            await queue.stop()
            queue.close()

    asyncio.run(exercise())


def test_skipped_post_single_write_tx_and_debounced_diagnostics_flush(tmp_path):
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from wuwaterm_telegram.bot import (
        CHANNEL_QUEUE_KEY,
        CHANNEL_REPLY_INDEX_KEY,
        BotConfig,
        _close_backend_on_shutdown,
    )
    from wuwaterm_telegram.channel import channel_post_handler
    from wuwaterm_telegram.channel_operations import CHANNEL_OPERATIONS_KEY, ChannelOperationRegistry
    from wuwaterm_telegram.channel_runtime import ChannelRuntime
    from wuwaterm_telegram.runtime_keys import (
        CHANNEL_RUNTIME_KEY,
        CHAT_SETTINGS_KEY,
        CONFIG_KEY,
        CORE_BACKEND_KEY,
    )

    async def exercise() -> None:
        path = tmp_path / "skipped_tx.db"
        now_dt = datetime.now(timezone.utc)
        now = [now_dt.timestamp()]
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: now[0])
        settings = ChatSettings(queue)
        settings.allow(-2001)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: now[0], diagnostics_flush_interval=5.0)
        settings.is_allowed(-2001)

        # Existing live reply must never be overwritten by remember_observed_without_reply.
        index.remember(-2001, 50, 50001, now=now[0])
        index.remember_observed_without_reply(-2001, 50, now=now[0])
        assert index.get_many(-2001, 50, now=now[0]) == (50001,)
        assert not index.was_observed_without_reply(-2001, 50, now=now[0])

        async def _aclose() -> None:
            return None

        config = BotConfig(channel_autotranslate=True, core_api_url="http://127.0.0.1:8788")
        app = SimpleNamespace(
            bot=SimpleNamespace(),
            bot_data={
                CONFIG_KEY: config,
                CHAT_SETTINGS_KEY: settings,
                CHANNEL_QUEUE_KEY: queue,
                CHANNEL_REPLY_INDEX_KEY: index,
                CHANNEL_RUNTIME_KEY: ChannelRuntime(max_active=4, max_pending=16, llm_calls_per_minute=60),
                CHANNEL_OPERATIONS_KEY: ChannelOperationRegistry(),
                CORE_BACKEND_KEY: SimpleNamespace(cached_meta=None, timeout_seconds=10.0, aclose=_aclose),
            },
        )
        ctx = SimpleNamespace(application=app, bot=app.bot)

        def photo_update(mid: int):
            msg = SimpleNamespace(
                message_id=mid, text=None, caption=None, text_html=None, caption_html=None,
                date=now_dt, edit_date=None, media_group_id=None, photo=[object()],
            )
            return SimpleNamespace(
                update_id=mid, message=msg, edited_message=None,
                effective_message=msg, effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
                effective_user=None,
            )

        statements: list[str] = []
        queue._conn.set_trace_callback(statements.append)
        await channel_post_handler(photo_update(9001), ctx)
        queue._conn.set_trace_callback(None)

        # Exactly 1 write transaction (remember_observed_without_reply); no pre-read SELECTs; diagnostics debounced.
        assert statements.count("BEGIN IMMEDIATE") == 1, statements
        assert not any("SELECT reply_ids" in s for s in statements), statements
        assert not any("queue_meta" in s for s in statements), statements
        assert index.was_observed_without_reply(-2001, 9001, now=now[0])
        assert len(index.missed_posts()) == 1

        # Multiple skipped posts within the debounce window stay at 1 tx/post; shutdown flushes all diagnostics once.
        statements.clear()
        queue._conn.set_trace_callback(statements.append)
        for mid in (9002, 9003, 9004):
            await channel_post_handler(photo_update(mid), ctx)
        assert statements.count("BEGIN IMMEDIATE") == 3
        await _close_backend_on_shutdown(app)
        assert statements.count("BEGIN IMMEDIATE") == 4

        with closing(ChannelTaskQueue(storage_path=path, clock=lambda: now[0])) as reopened:
            restored = ChannelReplyIndex(ttl_seconds=3600.0, queue=reopened, clock=lambda: now[0])
            assert len(restored.missed_posts()) == 4
            assert restored.last_channel_update is not None

        # Short debounce interval flushes automatically on the event-loop timer without explicit flush.
        timer_path = tmp_path / "skipped_timer.db"
        with closing(ChannelTaskQueue(storage_path=timer_path, persist_tasks=True)) as tq:
            tidx = ChannelReplyIndex(ttl_seconds=3600.0, queue=tq, diagnostics_flush_interval=0.05)
            await tidx.note_missed_post(1, MISSED_POST)
            assert tq.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'") == []
            await asyncio.sleep(0.12)
            rows = tq.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'")
            assert len(rows) == 1 and json.loads(rows[0][0])["missed_posts"] == [MISSED_POST]

    asyncio.run(exercise())


def test_next_expiry_ts_skips_unnecessary_prunes_and_triggers_on_expiry_and_rollback(tmp_path):
    now = [NOW]
    path = tmp_path / "expiry_cache.db"
    with closing(ChannelTaskQueue(storage_path=path, ttl_seconds=60.0, post_max_age_seconds=60.0, clock=lambda: now[0])) as queue:
        prune_calls = 0
        orig_prune_in_tx = queue._prune_expired_in_tx

        def counted_prune(*args, **kwargs):
            nonlocal prune_calls
            prune_calls += 1
            return orig_prune_in_tx(*args, **kwargs)

        queue._prune_expired_in_tx = counted_prune  # type: ignore[method-assign]

        # Empty queue: begin_delivery skips _prune_expired_in_tx completely.
        start = queue.begin_delivery(
            chat_id=-12, message_id=1, is_edit=False, update_id=1,
            message_date_ts=now[0], expected_chunks=1, now=now[0],
        )
        assert start.ok
        queue.finish_direct_delivery(-12, 1, now=now[0])
        assert prune_calls == 0

        # Enqueue task expiring at NOW + 60.
        task = queue.enqueue(
            chat_id=-12, message_id=2, chat_type="supergroup", plain="WAIT_EXPIRY",
            html=None, is_edit=False, update_id=2, message_date_ts=now[0],
            length_limit=4096, reason="timeout", initial_delay_seconds=30.0,
        )
        assert task is not None and prune_calls == 0

        # Before expiry (NOW + 30 < NOW + 60): begin_delivery and prune_expired skip _prune_expired_in_tx.
        now[0] = NOW + 30.0
        assert queue.prune_expired(now=now[0]) == 0
        start2 = queue.begin_delivery(
            chat_id=-12, message_id=3, is_edit=False, update_id=3,
            message_date_ts=now[0], expected_chunks=1, now=now[0],
        )
        assert start2.ok
        queue.finish_direct_delivery(-12, 3, now=now[0])
        assert prune_calls == 0

        # Clock rollback conservatively invalidates the cache so the next write checks DB.
        now[0] = NOW + 25.0
        start3 = queue.begin_delivery(
            chat_id=-12, message_id=4, is_edit=False, update_id=4,
            message_date_ts=now[0], expected_chunks=1, now=now[0],
        )
        assert start3.ok
        queue.finish_direct_delivery(-12, 4, now=now[0])
        assert prune_calls == 1
        assert queue.get(-12, 2) is not None  # still not expired

        # Reaching real expiry (NOW + 60) triggers _prune_expired_in_tx and removes the expired task.
        now[0] = NOW + 60.0
        start4 = queue.begin_delivery(
            chat_id=-12, message_id=5, is_edit=False, update_id=5,
            message_date_ts=now[0], expected_chunks=1, now=now[0],
        )
        assert start4.ok
        queue.finish_direct_delivery(-12, 5, now=now[0])
        assert prune_calls == 2
        assert queue.get(-12, 2) is None

        # After clearing all expiring work, subsequent deliveries skip pruning again.
        now[0] = NOW + 61.0
        start5 = queue.begin_delivery(
            chat_id=-12, message_id=6, is_edit=False, update_id=6,
            message_date_ts=now[0], expected_chunks=1, now=now[0],
        )
        assert start5.ok
        queue.finish_direct_delivery(-12, 6, now=now[0])
        assert prune_calls == 2


def test_retry_settled_by_confirm_reply_short_circuits_finish_lease(tmp_path):
    from datetime import datetime, timezone
    from types import SimpleNamespace
    from wuwaterm_telegram.bot import BotConfig
    from wuwaterm_telegram.channel import execute_queued_channel_task
    from wuwaterm_telegram.channel_operations import CHANNEL_OPERATIONS_KEY, ChannelOperationRegistry
    from wuwaterm_telegram.channel_runtime import ChannelRuntime
    from wuwaterm_telegram.runtime_keys import (
        CHANNEL_QUEUE_KEY,
        CHANNEL_REPLY_INDEX_KEY,
        CHANNEL_RUNTIME_KEY,
        CHAT_SETTINGS_KEY,
        CONFIG_KEY,
        CORE_BACKEND_KEY,
    )

    async def exercise() -> None:
        path = tmp_path / "retry_short_circuit.db"
        now_dt = datetime.now(timezone.utc)
        now = now_dt.timestamp()
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: now)
        settings = ChatSettings(queue)
        settings.allow(-2001)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: now)
        try:
            class FakeBackend:
                cached_meta = None
                timeout_seconds = 10.0

                async def lookup_exact(self, _query, **_kw):
                    return "Resonator"

                def retry_after_seconds(self):
                    return 0.0

            class FakeBot:
                async def send_message(self, **_kw):
                    return SimpleNamespace(message_id=77777)

            app = SimpleNamespace(
                bot=FakeBot(),
                bot_data={
                    CONFIG_KEY: BotConfig(channel_autotranslate=True, core_api_url="http://127.0.0.1:8788"),
                    CHAT_SETTINGS_KEY: settings,
                    CHANNEL_QUEUE_KEY: queue,
                    CHANNEL_REPLY_INDEX_KEY: index,
                    CHANNEL_RUNTIME_KEY: ChannelRuntime(max_active=4, max_pending=16, llm_calls_per_minute=60),
                    CHANNEL_OPERATIONS_KEY: ChannelOperationRegistry(),
                    CORE_BACKEND_KEY: FakeBackend(),
                },
            )
            task = queue.enqueue(
                chat_id=-2001, message_id=501, chat_type="supergroup",
                plain="共鸣者", html=None, is_edit=False, update_id=501,
                message_date_ts=now, length_limit=4096, reason="timeout", initial_delay_seconds=0.0,
            )
            assert task is not None

            finish_calls = 0
            orig_finish = queue._finish_lease

            def counted_finish(*args, **kwargs):
                nonlocal finish_calls
                finish_calls += 1
                return orig_finish(*args, **kwargs)

            queue._finish_lease = counted_finish  # type: ignore[method-assign]
            assert await queue.process_once(lambda t: execute_queued_channel_task(app, t), now=now) is True
            assert finish_calls == 0
            assert index.get_many(-2001, 501, now=now) == (77777,)
            assert queue.get(-2001, 501) is None
            assert queue.stats().completed == 1
        finally:
            queue.close()

    asyncio.run(exercise())


def test_flush_diagnostics_cancel_while_waiting_preserves_shared_background_task(tmp_path):
    import threading

    async def exercise() -> None:
        path = tmp_path / "flush_cancel_shield.db"
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: NOW, diagnostics_flush_interval=0.02)
        loop = asyncio.get_running_loop()
        worker_blocked = asyncio.Event()
        release_worker = threading.Event()
        try:
            def hold_write_worker() -> None:
                loop.call_soon_threadsafe(worker_blocked.set)
                assert release_worker.wait(5)

            blocker = asyncio.create_task(queue.run(hold_write_worker))
            await asyncio.wait_for(worker_blocked.wait(), timeout=3.0)

            await index.note_missed_post(1, MISSED_POST)
            # Wait for the debounce timer to spawn the shared background flush task.
            for _ in range(100):
                if index._diagnostics_flush_task is not None:
                    break
                await asyncio.sleep(0.01)
            bg_task = index._diagnostics_flush_task
            assert bg_task is not None and not bg_task.done()

            # An external caller awaiting flush_diagnostics() is cancelled while waiting on bg_task.
            caller = asyncio.create_task(index.flush_diagnostics())
            await asyncio.sleep(0.02)
            caller.cancel()
            with pytest.raises(asyncio.CancelledError):
                await caller

            # Shielding keeps the shared background flush task alive so it finishes persisting.
            assert not bg_task.cancelled()
            release_worker.set()
            await asyncio.gather(blocker, bg_task)
            assert not bg_task.cancelled()
            assert index._diagnostics_dirty is False
            rows = queue.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'")
            assert len(rows) == 1 and json.loads(rows[0][0])["missed_posts"] == [MISSED_POST]
        finally:
            release_worker.set()
            queue.close()

    asyncio.run(exercise())


def test_flush_diagnostics_cancel_before_commit_retains_dirty_flag(tmp_path, monkeypatch):
    async def exercise() -> None:
        path = tmp_path / "flush_cancel_dirty.db"
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: NOW, diagnostics_flush_interval=60.0)
        try:
            await index.note_missed_post(1, MISSED_POST)
            assert index._diagnostics_dirty is True
            assert queue.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'") == []

            entered = asyncio.Event()
            never = asyncio.Event()
            orig_run = queue.run

            async def blocked_run(*_args, **_kwargs):
                entered.set()
                await never.wait()

            monkeypatch.setattr(queue, "run", blocked_run)
            flusher = asyncio.create_task(index.flush_diagnostics())
            await asyncio.wait_for(entered.wait(), timeout=3.0)
            flusher.cancel()
            with pytest.raises(asyncio.CancelledError):
                await flusher

            # Cancelled before commit: dirty flag stays True and nothing was persisted yet.
            assert index._diagnostics_dirty is True
            assert queue.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'") == []

            # A subsequent flush persists the retained diagnostics cleanly.
            monkeypatch.setattr(queue, "run", orig_run)
            await index.flush_diagnostics()
            assert index._diagnostics_dirty is False
            rows = queue.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'")
            assert len(rows) == 1 and json.loads(rows[0][0])["missed_posts"] == [MISSED_POST]
        finally:
            queue.close()

    asyncio.run(exercise())


def _read_all_hot_bytes(db_path) -> bytes:
    return b"".join(
        p.read_bytes()
        for p in (
            db_path,
            db_path.with_name(f"{db_path.name}-wal"),
            db_path.with_name(f"{db_path.name}-shm"),
            db_path.with_name(f"{db_path.name}-journal"),
        )
        if p.exists()
    )


def test_hot_db_wal_shm_zero_plaintext_and_0600_modes_throughout_retry_lifecycle(tmp_path):
    now = [NOW]
    path = tmp_path / "channel_queue.db"
    p1 = "HOT_ZERO_PLAIN_ALPHA_7711 " + ("A" * 512)
    h1 = f"<b>HOT_ZERO_HTML_ALPHA_7711</b> {'<i>x</i>' * 80}"
    p2 = "HOT_ZERO_PLAIN_BETA_8822 " + ("B" * 512)
    h2 = f"<b>HOT_ZERO_HTML_BETA_8822</b> {'<u>y</u>' * 80}"
    sentinels = (b"HOT_ZERO_PLAIN_ALPHA_7711", b"HOT_ZERO_HTML_ALPHA_7711", b"HOT_ZERO_PLAIN_BETA_8822", b"HOT_ZERO_HTML_BETA_8822")

    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: now[0])) as queue:
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: now[0])
        t1 = queue.enqueue(
            chat_id=-12, message_id=901, chat_type="supergroup", plain=p1, html=h1,
            is_edit=False, update_id=1, message_date_ts=now[0], length_limit=4096, reason="timeout",
        )
        assert t1 is not None
        leased = queue.lease_due(now=now[0])
        assert leased is t1
        # Buffer a supersede edit while active task is translating.
        t2 = queue.enqueue(
            chat_id=-12, message_id=901, chat_type="supergroup", plain=p2, html=h2,
            is_edit=True, update_id=2, message_date_ts=now[0], length_limit=4096, reason="edit",
        )
        assert t2 is not None

        # Verify 0600 permissions on hot DB, WAL/SHM sidecars, and cold body DB.
        body_path = queue.body_storage_path
        assert body_path is not None and body_path.exists()
        if os.name == "posix":
            for file_path in (path, path.with_name(f"{path.name}-wal"), path.with_name(f"{path.name}-shm"), body_path):
                if file_path.exists():
                    assert stat.S_IMODE(file_path.stat().st_mode) == 0o600

        # Active retry + supersede queued: hot DB + WAL + SHM MUST have 0 bytes of plaintext/HTML.
        hot_during = _read_all_hot_bytes(path)
        for token in sentinels:
            assert token not in hot_during

        # Complete active task (promotes supersede) and then deliver + settle supersede.
        start1 = queue.begin_delivery(
            chat_id=-12, message_id=901, is_edit=False, update_id=1,
            message_date_ts=now[0], expected_chunks=1, lease_id=leased.lease_id, source="queue", now=now[0],
        )
        assert start1.ok
        index.remember_many(-12, 901, (5001,), now=now[0], delivery=(leased.lease_id, 1))
        leased2 = queue.lease_due(now=now[0])
        assert leased2 is not None and leased2.plain == p2 and leased2.html == h2
        start2 = queue.begin_delivery(
            chat_id=-12, message_id=901, is_edit=True, update_id=2,
            message_date_ts=now[0], expected_chunks=1, lease_id=leased2.lease_id, source="queue", now=now[0],
        )
        assert start2.ok
        index.remember_many(-12, 901, (5001,), now=now[0], delivery=(leased2.lease_id, 2))

        hot_after = _read_all_hot_bytes(path)
        cold_after = body_path.read_bytes()
        for token in sentinels:
            assert token not in hot_after
            assert token not in cold_after


def test_cold_body_db_lazy_creation_restart_recovery_and_zero_residue(tmp_path):
    now = [NOW]
    path = tmp_path / "channel_queue.db"
    body_path = path.with_name("channel_queue.bodies.db")

    # 1. Direct delivery path: cold body DB is NEVER created.
    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: now[0])) as queue:
        settings = ChatSettings(queue)
        settings.allow(-12)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: now[0])
        start = queue.begin_delivery(
            chat_id=-12, message_id=10, is_edit=False, update_id=10,
            message_date_ts=now[0], expected_chunks=1, now=now[0],
        )
        assert start.ok
        index.remember_many(-12, 10, (9010,), now=now[0], delivery=(None, 10))
        assert not body_path.exists()

    # 2. Failure enqueue lazily creates cold body DB, overwrites zero old body, and recovers across restart.
    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: now[0])) as queue:
        assert queue.enqueue(
            chat_id=-12, message_id=20, chat_type="supergroup",
            plain="COLD_OLD_OVERWRITTEN_BODY", html="<b>COLD_OLD_HTML</b>",
            is_edit=False, update_id=20, message_date_ts=now[0], length_limit=4096, reason="timeout",
        ) is not None
        assert body_path.exists()
        assert queue.enqueue(
            chat_id=-12, message_id=20, chat_type="supergroup",
            plain="COLD_NEW_SURVIVING_BODY", html="<i>COLD_NEW_HTML</i>",
            is_edit=True, update_id=21, message_date_ts=now[0], length_limit=4096, reason="edit",
        ) is not None
        assert b"COLD_OLD_OVERWRITTEN_BODY" not in body_path.read_bytes()
        assert b"COLD_OLD_HTML" not in body_path.read_bytes()
        assert b"COLD_NEW_SURVIVING_BODY" in body_path.read_bytes()

    # Reopen after restart: body recovers losslessly; cancel_pending zeros it immediately.
    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: now[0] + 1)) as reopened:
        recovered = reopened.get(-12, 20)
        assert recovered is not None
        assert recovered.plain == "COLD_NEW_SURVIVING_BODY"
        assert recovered.html == "<i>COLD_NEW_HTML</i>"
        assert reopened.cancel_pending(-12, 20, update_id=21) is True
        assert reopened.get(-12, 20) is None
        assert b"COLD_NEW_SURVIVING_BODY" not in body_path.read_bytes()
        assert b"COLD_NEW_HTML" not in body_path.read_bytes()
        assert b"COLD_NEW_SURVIVING_BODY" not in _read_all_hot_bytes(path)


def test_v3_to_v4_migration_lossless_and_scrubs_historical_plaintext(tmp_path):
    from wuwaterm_telegram.channel_queue import _SCHEMA_V3_SQL

    path = tmp_path / "channel_queue.db"
    p_act = "V3_ACTIVE_RETRY_SECRET_4411 " + ("Z" * 800)
    h_act = f"<b>V3_ACTIVE_HTML_4411</b> {'<em>q</em>' * 80}"
    p_old = "V3_TRANSLATING_OLD_SECRET_5522 " + ("Q" * 800)
    p_sup = "V3_SUPERSEDE_NEW_SECRET_6633 " + ("W" * 800)
    h_sup = f"<i>V3_SUPERSEDE_HTML_6633</i> {'<b>r</b>' * 80}"

    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("PRAGMA synchronous=EXTRA")
        db.execute("PRAGMA secure_delete=ON")
        db.executescript(_SCHEMA_V3_SQL)
        db.execute("PRAGMA user_version=3")
        db.execute("INSERT INTO chat_settings VALUES (-12, 1, 1)")
        db.execute(
            "INSERT INTO queue_meta VALUES ('diagnostics', ?)",
            (json.dumps({"last_channel_update": "2027-01-01T00:00:00+00:00", "missed_posts": [MISSED_POST]}),),
        )
        # Complete reply, partial reply, observed-without-reply.
        db.execute("INSERT INTO channel_posts (chat_id, message_id, reply_ids, reply_expected_chunks, reply_expires_at) VALUES (-12, 100, '[8001]', NULL, ?)", (NOW + 3600,))
        db.execute("INSERT INTO channel_posts (chat_id, message_id, reply_ids, reply_expected_chunks, reply_expires_at) VALUES (-12, 101, '[8002]', 2, ?)", (NOW + 3600,))
        db.execute("INSERT INTO channel_posts (chat_id, message_id, reply_ids, reply_expected_chunks, reply_expires_at) VALUES (-12, 102, NULL, NULL, ?)", (NOW + 3600,))
        # Active pending retry task with large plain + HTML.
        act_meta = json.dumps({
            "task_id": "v3-200", "chat_type": "supergroup", "is_edit": False, "update_id": 200,
            "message_date_ts": NOW, "length_limit": 4096, "attempts": 1, "updated_at": NOW,
            "last_reason": "timeout", "lease_id": None,
        })
        db.execute(
            "INSERT INTO channel_posts (chat_id, message_id, task_state, task_plain, task_html, task_meta, task_created_at, task_next_attempt_at, task_expires_at) "
            "VALUES (-12, 200, 'pending', ?, ?, ?, ?, ?, ?)",
            (p_act, h_act, act_meta, NOW, NOW + 5, NOW + 3600),
        )
        # Translating task + buffered supersede edit (recovery promotes supersede and drops old).
        old_meta = json.dumps({
            "task_id": "v3-201a", "chat_type": "supergroup", "is_edit": False, "update_id": 201,
            "message_date_ts": NOW, "length_limit": 4096, "attempts": 1, "updated_at": NOW,
            "last_reason": "timeout", "lease_id": 3,
        })
        sup_json = json.dumps({
            "task_id": "v3-201b", "chat_type": "supergroup", "plain": p_sup, "html": h_sup,
            "is_edit": True, "update_id": 202, "message_date_ts": NOW, "length_limit": 4096,
            "attempts": 0, "created_at": NOW + 1, "updated_at": NOW + 1,
            "next_attempt_at": NOW + 1, "expires_at": NOW + 3600, "last_reason": "edit",
        })
        db.execute(
            "INSERT INTO channel_posts (chat_id, message_id, task_state, task_plain, task_html, task_meta, task_created_at, task_next_attempt_at, task_expires_at, supersede_json, supersede_expires_at) "
            "VALUES (-12, 201, 'translating', ?, NULL, ?, ?, ?, ?, ?, ?)",
            (p_old, old_meta, NOW, NOW, NOW + 3600, sup_json, NOW + 3600),
        )
        # Existing delivery_unknown overlapping a reply row.
        unk_meta = json.dumps({
            "is_edit": True, "update_id": 300, "message_date_ts": NOW, "recorded_at": NOW,
            "updated_at": NOW, "reason": "TimedOut", "expected_chunks": 2, "lease_id": None,
            "source": "direct", "chat_type": "supergroup", "length_limit": 4096,
        })
        db.execute(
            "INSERT INTO channel_posts (chat_id, message_id, reply_ids, reply_expires_at, delivery_state, delivery_meta, delivery_expires_at) "
            "VALUES (-12, 300, '[8300]', ?, 'delivery_unknown', ?, ?)",
            (NOW + 3600, unk_meta, NOW + 3600),
        )
        db.commit()
    if os.name == "posix":
        os.chmod(path, 0o600)

    # Confirm v3 file contains all historical plaintext before migration.
    before_bytes = path.read_bytes()
    for token in (b"V3_ACTIVE_RETRY_SECRET_4411", b"V3_TRANSLATING_OLD_SECRET_5522", b"V3_SUPERSEDE_NEW_SECRET_6633"):
        assert token in before_bytes

    with closing(ChannelTaskQueue(storage_path=path, post_max_age_seconds=86400.0, clock=lambda: NOW + 2)) as queue:
        assert not queue.is_persistence_corrupt()
        assert queue.read_state("PRAGMA user_version")[0][0] == 4
        assert queue.read_state("PRAGMA journal_mode")[0][0] == "wal"
        cols = {r["name"] for r in queue.read_state("PRAGMA table_info(channel_posts)")}
        assert not (cols & {"task_plain", "task_html", "supersede_json"})

        settings = ChatSettings(queue)
        assert settings.is_allowed(-12) and settings.is_public(-12)
        index = ChannelReplyIndex(queue=queue, clock=lambda: NOW + 2)
        assert index.get_many(-12, 100) == (8001,)
        assert index.get_many(-12, 101) == (8002,) and index.is_partial_delivery(-12, 101)
        assert index.was_observed_without_reply(-12, 102)
        assert index.get_many(-12, 300) == (8300,)
        assert index.last_channel_update == "2027-01-01T00:00:00+00:00"
        assert index.missed_posts() == [MISSED_POST]

        t200 = queue.get(-12, 200)
        assert t200 is not None and t200.plain == p_act and t200.html == h_act
        t201 = queue.get(-12, 201)
        assert t201 is not None and t201.plain == p_sup and t201.html == h_sup and t201.is_edit and t201.update_id == 202
        u300 = queue.get_delivery_unknown(-12, 300)
        assert u300 is not None and u300.reason == "TimedOut" and u300.expected_chunks == 2

        # Hot DB + WAL + SHM MUST have ZERO bytes of any historical plaintext/HTML!
        hot_after = _read_all_hot_bytes(path)
        for token in (
            b"V3_ACTIVE_RETRY_SECRET_4411", b"V3_ACTIVE_HTML_4411",
            b"V3_TRANSLATING_OLD_SECRET_5522",
            b"V3_SUPERSEDE_NEW_SECRET_6633", b"V3_SUPERSEDE_HTML_6633",
        ):
            assert token not in hot_after

        # Dropped old translating body is also zeroed in cold DB.
        assert queue.body_storage_path is not None
        assert b"V3_TRANSLATING_OLD_SECRET_5522" not in queue.body_storage_path.read_bytes()


def test_orphan_cold_body_pruned_and_missing_cold_body_self_heals(tmp_path):
    now = [NOW]
    path = tmp_path / "channel_queue.db"
    body_path = path.with_name("channel_queue.bodies.db")

    # Seed two tasks + reply + delivery_unknown.
    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: now[0])) as queue:
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: now[0])
        index.remember(-12, 500, 9500, now=now[0])
        assert queue.mark_delivery_unknown(-12, 501, reason="TimedOut", now=now[0])
        assert queue.enqueue(
            chat_id=-12, message_id=502, chat_type="supergroup", plain="CORRUPT_MISSING_STARTUP",
            html=None, is_edit=False, update_id=1, message_date_ts=now[0], length_limit=4096, reason="timeout",
        ) is not None
        assert queue.enqueue(
            chat_id=-12, message_id=503, chat_type="supergroup", plain="HEALTHY_TASK_BODY",
            html=None, is_edit=False, update_id=2, message_date_ts=now[0], length_limit=4096, reason="timeout",
        ) is not None

    # Inject an orphan cold body row AND delete task 502's cold body row to simulate partial crash/corruption.
    with closing(sqlite3.connect(body_path)) as bdb:
        bdb.execute("INSERT INTO task_bodies (body_id, chat_id, message_id, plain, html) VALUES ('orphan-999', -12, 999, 'ORPHAN_SECRET_999', NULL)")
        bdb.execute("DELETE FROM task_bodies WHERE chat_id=-12 AND message_id=502")
        bdb.commit()

    # Startup recovery: prunes & zeros orphan body, drops bodyless 502 as failed, preserves 500/501/503!
    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: now[0] + 1)) as queue:
        assert not queue.is_persistence_corrupt()
        assert queue.get(-12, 502) is None
        assert queue.stats().failed == 1
        assert queue.get(-12, 503).plain == "HEALTHY_TASK_BODY"
        assert queue.has_delivery_unknown(-12, 501)
        assert ChannelReplyIndex(queue=queue, clock=lambda: now[0] + 1).get_many(-12, 500) == (9500,)
        assert b"ORPHAN_SECRET_999" not in body_path.read_bytes()

        # Runtime claim self-healing: add task 504 (earlier next_attempt_at) and 505, then delete 504's body mid-run.
        assert queue.enqueue(
            chat_id=-12, message_id=504, chat_type="supergroup", plain="MIDRUN_MISSING_504",
            html=None, is_edit=False, update_id=3, message_date_ts=now[0], length_limit=4096,
            reason="timeout", initial_delay_seconds=0.0,
        ) is not None
        assert queue.enqueue(
            chat_id=-12, message_id=505, chat_type="supergroup", plain="MIDRUN_VALID_505",
            html=None, is_edit=False, update_id=4, message_date_ts=now[0], length_limit=4096,
            reason="timeout", initial_delay_seconds=0.0,
        ) is not None
        # Claim 503 first so 504 is next in queue order.
        t503 = queue.lease_due(now=now[0] + 1)
        assert t503 is not None and t503.message_id == 503
        # Delete 504's cold body directly while queue is open.
        assert queue._body_conn is not None
        queue._body_conn.execute("DELETE FROM task_bodies WHERE chat_id=-12 AND message_id=504")
        # lease_due() must mark 504 failed and smoothly advance to valid task 505 without stalling!
        claimed = queue.lease_due(now=now[0] + 1)
        assert claimed is not None and claimed.message_id == 505 and claimed.plain == "MIDRUN_VALID_505"
        assert queue.get(-12, 504) is None
        assert queue.stats().failed == 2


@pytest.mark.parametrize("persist_tasks", [True, False])
def test_dual_connection_concurrent_reads_unblocked_by_active_write_and_close_no_deadlock(tmp_path, persist_tasks):
    import threading
    import time

    async def exercise() -> None:
        path = tmp_path / f"dual_conn_{persist_tasks}.db"
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=persist_tasks, clock=lambda: NOW)
        settings = ChatSettings(queue)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: NOW)
        try:
            assert await settings.change(-12, "allowed", True)
            await queue.run(index.remember, -12, 10, 9010, NOW)
            assert await queue.run(
                queue.mark_delivery_unknown,
                -12, 20, reason="TimedOut", is_edit=False, update_id=20, message_date_ts=NOW, now=NOW,
            )

            loop = asyncio.get_running_loop()
            tx_started = asyncio.Event()
            release_tx = threading.Event()

            def hold_active_write_tx() -> None:
                def _work(conn: sqlite3.Connection) -> None:
                    conn.execute(
                        "INSERT OR REPLACE INTO queue_meta VALUES ('busy_probe', '1')"
                    )
                    loop.call_soon_threadsafe(tx_started.set)
                    assert release_tx.wait(5)

                queue.write_state(_work)

            write_task = asyncio.create_task(queue.run(hold_active_write_tx))
            await asyncio.wait_for(tx_started.wait(), timeout=3.0)

            # While write_task holds BOTH _write_lock AND an open BEGIN IMMEDIATE transaction,
            # 50 concurrent run_read() calls MUST complete immediately on the dedicated read-only connection!
            t0 = time.perf_counter()

            async def one_read(i: int) -> None:
                assert await settings.allowed(-12) is True
                snap10 = await queue.run_read(queue.inspect_post, -12, 10, now=NOW, check_allowed=settings.is_allowed)
                assert snap10.allowed is True and snap10.reply_ids == (9010,)
                snap20 = await queue.run_read(queue.inspect_post, -12, 20, now=NOW, check_allowed=settings.is_allowed)
                assert snap20.delivery_unknown is not None and snap20.delivery_unknown.reason == "TimedOut"
                assert await queue.run_read(index.get_many, -12, 10, NOW) == (9010,)

            await asyncio.wait_for(asyncio.gather(*(one_read(i) for i in range(50))), timeout=2.0)
            elapsed = time.perf_counter() - t0
            assert not write_task.done(), "reads should have finished while write tx was still open"
            assert elapsed < 1.5

            release_tx.set()
            await write_task

            # Closing via queue.run(queue.close) while concurrent reads are submitted must not deadlock.
            reads = [asyncio.create_task(settings.allowed(-12)) for _ in range(10)]
            close_task = asyncio.create_task(queue.run(queue.close))
            results = await asyncio.wait_for(asyncio.gather(*reads, close_task), timeout=3.0)
            assert all(isinstance(r, bool) for r in results[:-1])
            assert queue._conn is None and queue._read_conn is None
        finally:
            queue.close()

    asyncio.run(exercise())


@pytest.mark.parametrize("persist_tasks", [True, False])
def test_same_tx_expire_promote_and_overwrite_wipes_old_supersede_body(tmp_path, persist_tasks):
    now = [1000.0]
    path = tmp_path / f"same_tx_promote_overwrite_{persist_tasks}.db"
    with closing(
        ChannelTaskQueue(
            storage_path=path, persist_tasks=persist_tasks, ttl_seconds=60.0,
            base_backoff_seconds=0.0, clock=lambda: now[0],
        )
    ) as queue:
        t1 = queue.enqueue(
            chat_id=-12, message_id=701, chat_type="supergroup",
            plain="SECRET_ACTIVE_BODY_1", html="<b>SECRET_ACTIVE_BODY_1</b>",
            is_edit=False, update_id=1, message_date_ts=None, length_limit=4096, reason="timeout",
        )
        assert t1 is not None and queue.lease_due(now=now[0]) is t1

        now[0] = 1030.0
        t2 = queue.enqueue(
            chat_id=-12, message_id=701, chat_type="supergroup",
            plain="SECRET_SUPERSEDE_BODY_2", html="<i>SECRET_SUPERSEDE_BODY_2</i>",
            is_edit=True, update_id=2, message_date_ts=None, length_limit=4096, reason="edit",
        )
        assert t2 is not None

        # At t=1070, active (expires 1060) expires and promotes t2 (expires 1090),
        # and within the SAME transaction the newer edit overwrites promoted t2.
        now[0] = 1070.0
        t3 = queue.enqueue(
            chat_id=-12, message_id=701, chat_type="supergroup",
            plain="SECRET_NEW_BODY_3", html="<u>SECRET_NEW_BODY_3</u>",
            is_edit=True, update_id=3, message_date_ts=None, length_limit=4096, reason="edit",
        )
        assert t3 is not None and t3.plain == "SECRET_NEW_BODY_3" and t3.update_id == 3

        if persist_tasks:
            body_path = queue.body_storage_path
            assert body_path is not None and body_path.exists()
            with closing(sqlite3.connect(body_path)) as bdb:
                rows = bdb.execute("SELECT plain, html FROM task_bodies").fetchall()
            assert rows == [("SECRET_NEW_BODY_3", "<u>SECRET_NEW_BODY_3</u>")]
            raw_cold = body_path.read_bytes()
            assert b"SECRET_ACTIVE_BODY_1" not in raw_cold
            assert b"SECRET_SUPERSEDE_BODY_2" not in raw_cold
            assert b"SECRET_NEW_BODY_3" in raw_cold
            raw_hot = _read_all_hot_bytes(path)
            for token in (b"SECRET_ACTIVE_BODY_1", b"SECRET_SUPERSEDE_BODY_2", b"SECRET_NEW_BODY_3"):
                assert token not in raw_hot
        else:
            bodies = list(queue._mem_bodies.values())
            assert bodies == [("SECRET_NEW_BODY_3", "<u>SECRET_NEW_BODY_3</u>")]
            assert not any("SECRET_SUPERSEDE_BODY_2" in p for p, _ in bodies)
            assert not any("SECRET_ACTIVE_BODY_1" in p for p, _ in bodies)


def test_corrupt_persistence_concurrent_read_and_run_close_no_deadlock(tmp_path):
    async def exercise() -> None:
        path = tmp_path / "corrupt_deadlock.db"
        path.write_bytes(b"definitely-not-a-sqlite-database")
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW)
        settings = ChatSettings(queue)
        try:
            assert queue.is_persistence_corrupt() is True
            assert queue._read_conn is None

            reads = [
                asyncio.create_task(queue.run_read(settings.is_allowed, -10))
                for _ in range(12)
            ]
            snaps = [
                asyncio.create_task(queue.run_read(queue.inspect_post, -10, i, now=NOW, check_allowed=settings.is_allowed))
                for i in range(6)
            ]
            close_task = asyncio.create_task(queue.run(queue.close))
            results = await asyncio.wait_for(asyncio.gather(*reads, *snaps, close_task), timeout=2.0)
            assert all(r is False for r in results[:12])
            assert all(s.allowed is False for s in results[12:18])
        finally:
            queue.close()

    asyncio.run(exercise())


def test_persist_tasks_false_inspect_post_no_torn_snapshot_during_mark_unknown(tmp_path):
    async def exercise() -> None:
        path = tmp_path / "no_torn_snapshot.db"
        queue = ChannelTaskQueue(storage_path=path, persist_tasks=False, clock=lambda: NOW)
        index = ChannelReplyIndex(ttl_seconds=3600.0, queue=queue, clock=lambda: NOW)
        try:
            post_ids = list(range(1, 31))
            for mid in post_ids:
                await queue.run(index.remember_observed_without_reply, -12, mid, NOW)

            torn_snapshots: list[tuple[int, bool, object]] = []
            stop = asyncio.Event()
            active_mid = [post_ids[0]]

            async def reader_loop() -> None:
                while not stop.is_set():
                    mid = active_mid[0]
                    snap = await queue.run_read(queue.inspect_post, -12, mid, now=NOW)
                    if not snap.observed_without_reply and snap.delivery_unknown is None:
                        torn_snapshots.append((mid, snap.observed_without_reply, snap.delivery_unknown))
                    await asyncio.sleep(0)

            reader = asyncio.create_task(reader_loop())
            try:
                for mid in post_ids:
                    active_mid[0] = mid
                    assert await queue.run(
                        queue.mark_delivery_unknown,
                        -12, mid, reason="TimedOut", is_edit=False, update_id=mid, message_date_ts=NOW, now=NOW,
                    )
                    # Post-commit snapshot must immediately see delivery_unknown.
                    snap = await queue.run_read(queue.inspect_post, -12, mid, now=NOW)
                    assert snap.delivery_unknown is not None and snap.delivery_unknown.reason == "TimedOut"
            finally:
                stop.set()
                await reader

            assert torn_snapshots == []
        finally:
            queue.close()

    asyncio.run(exercise())


def test_failed_lazy_body_db_and_new_hot_db_creation_leave_no_zero_byte_file(tmp_path, monkeypatch):
    # 1. Inject failure during first lazy creation of <stem>.bodies.db -> no 0-byte leftover, later enqueue & restart succeed.
    path = tmp_path / "lazy_body_fail.db"
    body_path = path.with_name("lazy_body_fail.bodies.db")
    orig_connect = sqlite3.connect
    failed_body_once = [False]

    def flaky_body_connect(target, *args, **kwargs):
        if str(target) == str(body_path) and not failed_body_once[0]:
            failed_body_once[0] = True
            raise sqlite3.OperationalError("injected cold body open failure")
        return orig_connect(target, *args, **kwargs)

    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: NOW)) as queue:
        assert not body_path.exists()
        monkeypatch.setattr(sqlite3, "connect", flaky_body_connect)
        assert queue.enqueue(
            chat_id=-12, message_id=801, chat_type="supergroup", plain="RETRY_AFTER_TRANSIENT_ERR",
            html=None, is_edit=False, update_id=1, message_date_ts=NOW, length_limit=4096, reason="timeout",
        ) is None
        assert failed_body_once[0] is True
        assert not body_path.exists(), "failed lazy body DB creation must not leave a 0-byte file"

        # Subsequent enqueue succeeds cleanly and persists across restart.
        t = queue.enqueue(
            chat_id=-12, message_id=801, chat_type="supergroup", plain="RETRY_AFTER_TRANSIENT_ERR",
            html=None, is_edit=False, update_id=1, message_date_ts=NOW, length_limit=4096, reason="timeout",
        )
        assert t is not None and body_path.exists() and body_path.stat().st_size > 0

    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, clock=lambda: NOW + 1)) as reopened:
        assert reopened.is_persistence_corrupt() is False
        assert reopened.get(-12, 801).plain == "RETRY_AFTER_TRANSIENT_ERR"

    # 2. Inject failure during brand-new hot .db creation -> no 0-byte leftover, next startup succeeds.
    hot_path = tmp_path / "new_hot_fail.db"
    failed_hot_once = [False]

    def flaky_hot_connect(target, *args, **kwargs):
        if str(target) == str(hot_path) and not failed_hot_once[0]:
            failed_hot_once[0] = True
            raise sqlite3.OperationalError("injected new hot db failure")
        return orig_connect(target, *args, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", flaky_hot_connect)
    with closing(ChannelTaskQueue(storage_path=hot_path, persist_tasks=True, clock=lambda: NOW)) as failed_q:
        assert failed_q.is_persistence_corrupt() is True
    assert failed_hot_once[0] is True
    assert not hot_path.exists(), "failed new hot DB creation must not leave a 0-byte file"

    with closing(ChannelTaskQueue(storage_path=hot_path, persist_tasks=True, clock=lambda: NOW)) as clean_q:
        assert clean_q.is_persistence_corrupt() is False


def test_failed_cold_body_delete_marks_unhealthy_and_retries_until_erased(tmp_path, monkeypatch):
    now = [NOW]
    path = tmp_path / "delete_retry.db"
    body_path = path.with_name("delete_retry.bodies.db")
    secret = "SECRET_PENDING_DELETE_RETRY_99"

    with closing(ChannelTaskQueue(storage_path=path, persist_tasks=True, base_backoff_seconds=0.0, clock=lambda: now[0])) as queue:
        assert queue.enqueue(
            chat_id=-12, message_id=901, chat_type="supergroup", plain=secret, html=f"<b>{secret}</b>",
            is_edit=False, update_id=1, message_date_ts=now[0], length_limit=4096, reason="timeout",
        ) is not None
        assert secret.encode() in body_path.read_bytes()

        orig_delete = queue._bodies.delete_many
        should_fail = [True]

        def fail_while_flagged(ids):
            if should_fail[0]:
                raise sqlite3.OperationalError("injected cold delete failure")
            return orig_delete(ids)

        monkeypatch.setattr(queue._bodies, "delete_many", fail_while_flagged)
        assert queue.cancel_pending(-12, 901, update_id=1) is True
        st = queue.stats()
        assert st.last_persist_ok is False
        assert st.persist_failures >= 1
        assert queue._bodies.pending_deletes
        assert secret.encode() in body_path.read_bytes()

        # Once cold DB recovers, a subsequent prune_expired() retries pending deletes and wipes all plaintext bytes.
        should_fail[0] = False
        queue.prune_expired(now=now[0])
        assert not queue._bodies.pending_deletes
        assert queue.stats().last_persist_ok is True
        assert secret.encode() not in body_path.read_bytes()
        assert secret.encode() not in _read_all_hot_bytes(path)
