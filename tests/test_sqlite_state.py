"""Upgrade the release layout and interrupt the two sides of the commit."""
import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import stat

import pytest

from wuwaterm_telegram.channel_queue import ChannelTaskQueue, export_v1_state
from wuwaterm_telegram.channel_reply_index import ChannelReplyIndex
from wuwaterm_telegram.settings import ChatSettings


NOW = 1800000000.0
REPLIES = {
    "version": 1,
    "entries": [{"chat_id": -12, "message_id": 11, "expires_at": NOW + 300,
                 "reply_message_ids": [41, 42], "expected_chunks": 3}],
    "observed": [{"chat_id": -12, "message_id": 13, "expires_at": NOW + 300}],
    "last_channel_update": "2026-12-13T18:00:00+00:00",
    "missed_posts": [{"at": "2026-12-13T18:00:00+00:00", "outcome": "rule",
                      "reason": "no_text", "length": 0, "edit": False, "media": "photo"}],
}


@pytest.fixture
def release(tmp_path):
    path = tmp_path / "channel_queue.db"
    with closing(sqlite3.connect(path)) as db:
        db.executescript((Path(__file__).parent / "fixtures/telegram-v0.20.12.sql").read_text())
        assert db.execute("PRAGMA journal_mode").fetchone() == ("delete",)
    (tmp_path / "chat_settings.json").write_text('{"public":{"-12":true},"allowed":[-12]}')
    (tmp_path / "channel_replies.json").write_text(json.dumps(REPLIES))
    return path


@pytest.mark.parametrize("failure", ["rename", "source_mode", "archive_mode", "sync"])
def test_upgrade_and_restart_after_archive_failure(release, monkeypatch, caplog, failure):
    from wuwaterm_telegram import channel_queue

    originals = {p: p.read_bytes() for p in release.parent.glob("*.json")}
    with monkeypatch.context() as patch:
        def fail_archive(*args):
            raise PermissionError("private failure details")

        enforce_mode = channel_queue._enforce_mode_0600

        def check_mode(path):
            if ((failure == "source_mode" and path in originals)
                    or (failure == "archive_mode" and path.suffix == ".bak")):
                fail_archive()
            enforce_mode(path)

        if failure == "rename":
            patch.setattr(os, "replace", fail_archive)
        elif failure == "sync":
            patch.setattr(channel_queue, "sync_parent", fail_archive)
        else:
            patch.setattr(channel_queue, "_enforce_mode_0600", check_mode)
        queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    assert not queue.is_persistence_corrupt()
    assert "archive failed" in caplog.text
    assert "private failure details" not in caplog.text and str(release.parent) not in caplog.text
    assert all(p.read_bytes() == raw for p, raw in originals.items())
    settings = ChatSettings(queue)
    assert settings.is_allowed(-12) and settings.is_public(-12)
    index = ChannelReplyIndex(queue=queue, clock=lambda: NOW)
    assert index.get_many(-12, 11) == (41, 42) and index.expected_chunks(-12, 11) == 3
    assert index.was_observed_without_reply(-12, 13)
    assert index.missed_posts() == REPLIES["missed_posts"]
    assert index.last_channel_update == REPLIES["last_channel_update"]
    assert queue.get_delivery_unknown(-12, 12).is_edit
    assert queue.get(-12, 11).is_edit and queue.get(-12, 11).plain == "pending edit"
    settings.disallow(-12)
    index.remember_many(-12, 11, (41, 42, 43))
    queue.close()

    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    for path, raw in originals.items():
        assert not path.exists()
        backup, = path.parent.glob(path.name + ".migrated.*.bak")
        assert backup.read_bytes() == raw
        assert stat.S_IMODE(backup.stat().st_mode) == 0o600
    assert not ChatSettings(queue).is_allowed(-12)
    assert ChatSettings(queue).is_public(-12)
    index = ChannelReplyIndex(queue=queue, clock=lambda: NOW)
    assert index.get_many(-12, 11) == (41, 42, 43)
    assert not index.is_partial_delivery(-12, 11)
    assert queue.get(-12, 11).update_id == 120
    assert queue.get_delivery_unknown(-12, 12).is_edit
    assert queue.get(-12, 12) is None
    assert not asyncio.run(queue.process_once(lambda _: pytest.fail("unexpected replay")))
    assert queue.read_state("PRAGMA user_version")[0][0] == 2
    queue.close()


def test_bad_second_file_rolls_back_schema_and_first_file(release):
    settings = release.with_name("chat_settings.json")
    settings.write_text('{"allowed":[true]}')
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    assert queue.is_persistence_corrupt()
    assert not queue.reset_corrupt_persistence()[0]
    assert json.loads(release.with_name("channel_replies.json").read_text()) == REPLIES
    assert settings.read_text() == '{"allowed":[true]}'
    with closing(sqlite3.connect(release)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (1,)
        assert not db.execute("SELECT 1 FROM sqlite_schema WHERE name='reply_index'").fetchone()
        assert db.execute("SELECT plain FROM queue_tasks").fetchone() == ("pending edit",)
        assert db.execute("SELECT state FROM delivery_records").fetchone() == ("delivery_unknown",)
    settings.write_text('{"allowed":[-12]}')
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    assert ChatSettings(queue).is_allowed(-12)
    assert queue.has_delivery_unknown(-12, 12)
    queue.close()


def test_failed_commit_keeps_delivery_gate_and_previous_chunks(release):
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW + 10)
    index = ChannelReplyIndex(queue=queue, clock=lambda: NOW + 10)
    task = queue.lease_due()
    assert queue.begin_delivery(chat_id=-12, message_id=11, is_edit=True, update_id=120,
                                message_date_ts=NOW, lease_id=task.lease_id, expected_chunks=3).ok
    queue.write_state(lambda db: db.execute(
        "CREATE TRIGGER abort_settle BEFORE DELETE ON delivery_records "
        "BEGIN SELECT RAISE(ABORT, 'injected'); END"
    ))
    with pytest.raises(OSError):
        index.remember_many(-12, 11, (41, 42, 43), delivery=(task.lease_id, 120))
    assert index.get_many(-12, 11) == (41, 42)
    assert queue.get(-12, 11).state == "delivering"
    queue.close()
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW + 11)
    assert queue.get_delivery_unknown(-12, 11).is_edit
    assert not asyncio.run(queue.process_once(lambda _: pytest.fail("uncertain edit replayed")))
    queue.close()


def test_default_does_not_write_queue_bodies_or_replace_disk_queue(release):
    queue = ChannelTaskQueue(storage_path=release, persist_tasks=False, clock=lambda: NOW)
    assert not queue.persistence_enabled()
    assert queue.enqueue(chat_id=-12, message_id=21, chat_type="supergroup", plain="memory-only",
                         html=None, is_edit=False, update_id=123, message_date_ts=NOW,
                         length_limit=4096, reason="timeout")
    assert queue.get(-12, 21).plain == "memory-only"
    ChatSettings(queue).allow(-13)
    queue.close()
    assert b"memory-only" not in release.read_bytes()
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    assert queue.get(-12, 21) is None
    assert queue.get(-12, 11).plain == "pending edit"
    assert queue.has_delivery_unknown(-12, 12)
    assert ChatSettings(queue).is_allowed(-13)
    queue.close()


def test_v1_rollback_uses_current_state_without_overwriting_files(release):
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    ChatSettings(queue).disallow(-12)
    ChatSettings(queue).allow(-13)
    queue.close()
    destination = release.parent / "rollback"
    export_v1_state(release, destination)
    with pytest.raises(FileExistsError):
        export_v1_state(release, destination)
    assert json.loads((destination / "chat_settings.json").read_text())["allowed"] == [-13]
    assert json.loads((destination / "channel_replies.json").read_text()) == REPLIES
    with closing(sqlite3.connect(destination / "channel_queue.db")) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (1,)
        assert db.execute("SELECT is_edit FROM queue_tasks").fetchone() == (1,)
        assert db.execute("SELECT state FROM delivery_records").fetchone() == ("delivery_unknown",)
    with closing(sqlite3.connect(release)) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (2,)

@pytest.mark.parametrize("is_edit,state,unknown", [
    (False, "delivering", False),
    (True, "delivering", True),
    (False, "delivery_unknown", True),
])
def test_only_a_v1_original_can_be_proved_by_complete_ids(release, is_edit, state, unknown):
    with closing(sqlite3.connect(release)) as db, db:
        db.execute("UPDATE delivery_records SET state=?, is_edit=?", (state, is_edit))
    release.with_name("channel_replies.json").write_text(json.dumps({
        "version": 1, "entries": [{"chat_id": -12, "message_id": 12, "expires_at": NOW + 600,
                                    "reply_message_ids": [71]}],
    }))
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    assert queue.has_delivery_unknown(-12, 12) is unknown
    assert queue.get(-12, 12) is None
    queue.close()


def test_files_migrate_independently_when_one_arrives_later(release):
    settings = release.with_name("chat_settings.json")
    settings.rename(release.with_name("late"))
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    assert ChannelReplyIndex(queue=queue, clock=lambda: NOW).is_partial_delivery(-12, 11)
    queue.close()
    release.with_name("late").rename(settings)
    stale = release.with_name("channel_replies.json")
    stale.write_text('{"version":1,"entries":[]}')
    queue = ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
    assert ChatSettings(queue).is_allowed(-12)
    assert ChannelReplyIndex(queue=queue, clock=lambda: NOW).is_partial_delivery(-12, 11)
    assert stale.exists() and not settings.exists()
    queue.close()


def test_empty_lease_does_not_compete_with_writer(tmp_path):
    path = tmp_path / "queue.db"
    with closing(ChannelTaskQueue(storage_path=path)) as queue, closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        queue._conn.execute("PRAGMA busy_timeout=0")
        statements = []
        queue._conn.set_trace_callback(statements.append)
        assert queue.lease_due() is None
        assert "BEGIN IMMEDIATE" not in statements


def test_idle_lease_skips_writer_and_rechecks_after_competing_claim(release, monkeypatch):
    with closing(ChannelTaskQueue(storage_path=release, clock=lambda: NOW)) as queue, closing(
        ChannelTaskQueue(storage_path=release, clock=lambda: NOW)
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
    asyncio.run(index.note_missed_post(1, REPLIES["missed_posts"][0]))
    assert statements.count("BEGIN IMMEDIATE") == 1
    trail = json.loads(queue.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'")[0][0])
    assert trail == {"last_channel_update": index.last_channel_update, "missed_posts": REPLIES["missed_posts"]}
    asyncio.run(index.forget_missed_posts(1))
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
