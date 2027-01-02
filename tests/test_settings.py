from __future__ import annotations

import asyncio
from pathlib import Path
from threading import Barrier, Thread

import pytest

from wuwaterm_telegram.channel_queue import ChannelTaskQueue
from wuwaterm_telegram.limits import SlidingWindowRateLimiter
from wuwaterm_telegram.settings import ChatSettings


def open_settings(path: Path) -> ChatSettings:
    return ChatSettings(ChannelTaskQueue(storage_path=path.with_name("channel_queue.db")))


def test_default_is_closed_when_db_missing(tmp_path: Path):
    settings = open_settings(tmp_path / "channel_queue.db")
    try:
        assert settings.is_public(-2001) is False
        assert settings.is_allowed(-2001) is False
    finally:
        settings.queue.close()


def test_set_public_off_then_on_persists(tmp_path: Path):
    path = tmp_path / "channel_queue.db"
    a = open_settings(path)
    try:
        a.set_public(-2001, True)
        a.set_public(-2001, False)
    finally:
        a.queue.close()

    b = open_settings(path)
    try:
        assert b.is_public(-2001) is False
    finally:
        b.queue.close()


def test_corrupt_db_loads_closed_and_mutation_refuses_to_overwrite(tmp_path: Path):
    path = tmp_path / "channel_queue.db"
    original = b"{this is not a sqlite database}"
    path.write_bytes(original)

    settings = open_settings(path)
    try:
        assert settings.is_public(-2001) is False
        assert settings.is_allowed(-2001) is False
        assert settings.allowed_chats() == []
        assert settings.public_count() == 0

        with pytest.raises(OSError):
            settings.set_public(-2001, True)
        with pytest.raises(OSError):
            settings.allow(-2001)

        assert settings.is_public(-2001) is False
        assert path.read_bytes() == original
    finally:
        settings.queue.close()


def test_independent_chats_have_independent_state(tmp_path: Path):
    settings = open_settings(tmp_path / "channel_queue.db")
    try:
        settings.set_public(-2001, True)
        settings.set_public(-2002, False)

        assert settings.is_public(-2001) is True
        assert settings.is_public(-2002) is False
        assert settings.is_public(-2003) is False  # untouched chat defaults to closed
    finally:
        settings.queue.close()


def test_save_failure_rolls_back_public(tmp_path: Path, monkeypatch):
    settings = open_settings(tmp_path / "channel_queue.db")
    try:
        def boom(*_args):
            raise OSError("disk full")

        monkeypatch.setattr(settings.queue, "write_state", boom)
        with pytest.raises(OSError):
            settings.set_public(-2001, True)
        assert settings.is_public(-2001) is False
    finally:
        settings.queue.close()


def test_allowlist_round_trips_and_persists(tmp_path: Path):
    path = tmp_path / "channel_queue.db"
    settings = open_settings(path)
    try:
        assert settings.is_allowed(-2001) is False
        assert settings.allow(-2001) is True
        assert settings.is_allowed(-2001) is True
        assert settings.allow(-2001) is False  # idempotent, no change
    finally:
        settings.queue.close()

    reloaded = open_settings(path)
    try:
        assert reloaded.is_allowed(-2001) is True
        assert reloaded.is_allowed(-2002) is False
        assert reloaded.allowed_chats() == [-2001]
    finally:
        reloaded.queue.close()


def test_disallow_removes_from_allowlist(tmp_path: Path):
    path = tmp_path / "channel_queue.db"
    a = open_settings(path)
    try:
        a.allow(-2001)
        a.allow(-2002)
        assert a.disallow(-2001) is True
        assert a.disallow(-2001) is False  # already gone
    finally:
        a.queue.close()

    b = open_settings(path)
    try:
        assert b.is_allowed(-2001) is False
        assert b.is_allowed(-2002) is True
        assert b.allowed_chats() == [-2002]
    finally:
        b.queue.close()


def test_save_failure_rolls_back_allowlist(tmp_path: Path, monkeypatch):
    settings = open_settings(tmp_path / "channel_queue.db")
    try:
        def boom(*_args):
            raise OSError("disk full")

        monkeypatch.setattr(settings.queue, "write_state", boom)
        with pytest.raises(OSError):
            settings.allow(-2001)
        assert settings.is_allowed(-2001) is False
    finally:
        settings.queue.close()


def test_save_failure_keeps_disallow_removed(tmp_path: Path, monkeypatch):
    # disallow is fail-closed: a write failure must NOT roll the removal back,
    # so a /revoke whose save fails still denies service for this session.
    path = tmp_path / "channel_queue.db"
    settings = open_settings(path)
    try:
        settings.allow(-2001)
        assert settings.is_allowed(-2001) is True

        def boom(*_args):
            raise OSError("disk full")

        monkeypatch.setattr(settings.queue, "write_state", boom)
        with pytest.raises(OSError):
            settings.disallow(-2001)
        assert settings.is_allowed(-2001) is False
    finally:
        settings.queue.close()

    reloaded = open_settings(path)
    try:
        assert reloaded.is_allowed(-2001) is True
    finally:
        reloaded.queue.close()


def test_disallow_retry_after_failed_save_persists(tmp_path: Path, monkeypatch):
    path = tmp_path / "channel_queue.db"
    settings = open_settings(path)
    try:
        settings.allow(-2001)

        real_save = settings.queue.write_state
        calls = {"n": 0}

        def flaky(*args):
            calls["n"] += 1
            if calls["n"] == 1:
                raise OSError("disk full")
            return real_save(*args)

        monkeypatch.setattr(settings.queue, "write_state", flaky)
        with pytest.raises(OSError):
            settings.disallow(-2001)
        assert settings.is_allowed(-2001) is False
        reloaded = open_settings(path)
        try:
            assert reloaded.is_allowed(-2001) is True
        finally:
            reloaded.queue.close()

        settings.disallow(-2001)
    finally:
        settings.queue.close()

    reloaded = open_settings(path)
    try:
        assert reloaded.is_allowed(-2001) is False
    finally:
        reloaded.queue.close()


def test_failed_stale_revoke_does_not_resurrect_other_revocation(
    tmp_path: Path, monkeypatch
):
    path = tmp_path / "channel_queue.db"
    seed = open_settings(path)
    seed.allow(-2001)
    seed.allow(-2002)
    seed.queue.close()

    stale = open_settings(path)
    revoker = open_settings(path)
    try:
        # Warm stale's read cache before the external revocation so we also
        # prove write failure invalidates the read cache and resyncs SQLite.
        assert stale.is_allowed(-2002) is True
        assert revoker.disallow(-2002) is True

        def boom(*_args):
            raise OSError("disk full")

        monkeypatch.setattr(stale.queue, "write_state", boom)
        with pytest.raises(OSError):
            stale.disallow(-2001)

        assert stale.is_allowed(-2001) is False
        assert stale.is_allowed(-2002) is False
    finally:
        stale.queue.close()
        revoker.queue.close()

    reloaded = open_settings(path)
    try:
        assert reloaded.is_allowed(-2001) is True
        assert reloaded.is_allowed(-2002) is False
    finally:
        reloaded.queue.close()


def test_stale_instances_preserve_independent_updates(tmp_path: Path):
    path = tmp_path / "channel_queue.db"
    first = open_settings(path)
    stale = open_settings(path)
    try:
        assert first.allow(-2001) is True
        assert stale.set_public(-3001, True) is True
    finally:
        first.queue.close()
        stale.queue.close()

    reloaded = open_settings(path)
    try:
        assert reloaded.is_allowed(-2001) is True
        assert reloaded.is_public(-3001) is True
    finally:
        reloaded.queue.close()


def test_stale_instance_cannot_resurrect_revoked_chat(tmp_path: Path):
    path = tmp_path / "channel_queue.db"
    seed = open_settings(path)
    seed.allow(-2001)
    seed.queue.close()

    revoker = open_settings(path)
    stale = open_settings(path)
    try:
        assert revoker.disallow(-2001) is True
        assert stale.set_public(-3001, True) is True
    finally:
        revoker.queue.close()
        stale.queue.close()

    reloaded = open_settings(path)
    try:
        assert reloaded.is_allowed(-2001) is False
        assert reloaded.is_public(-3001) is True
    finally:
        reloaded.queue.close()


def test_concurrent_instances_serialize_without_lost_updates(tmp_path: Path):
    path = tmp_path / "channel_queue.db"
    first = open_settings(path)
    second = open_settings(path)
    barrier = Barrier(3)
    errors: list[BaseException] = []

    def run(action):
        try:
            barrier.wait()
            action()
        except BaseException as exc:
            errors.append(exc)

    threads = [
        Thread(target=run, args=(lambda: first.allow(-2001),)),
        Thread(target=run, args=(lambda: second.set_public(-3001, True),)),
    ]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join(timeout=5)
    first.queue.close()
    second.queue.close()

    assert not errors
    assert all(not thread.is_alive() for thread in threads)
    reloaded = open_settings(path)
    try:
        assert reloaded.is_allowed(-2001) is True
        assert reloaded.is_public(-3001) is True
    finally:
        reloaded.queue.close()


def test_set_public_off_failure_remains_denied_in_memory(tmp_path: Path, monkeypatch):
    path = tmp_path / "channel_queue.db"
    settings = open_settings(path)
    try:
        settings.set_public(-2001, True)

        def boom(*_args):
            raise OSError("disk full")

        monkeypatch.setattr(settings.queue, "write_state", boom)
        with pytest.raises(OSError):
            settings.set_public(-2001, False)

        assert settings.is_public(-2001) is False
    finally:
        settings.queue.close()

    reloaded = open_settings(path)
    try:
        assert reloaded.is_public(-2001) is True
    finally:
        reloaded.queue.close()


def test_async_reads_use_write_through_cache_without_sqlite_thread_hops(tmp_path: Path, monkeypatch):
    async def exercise() -> None:
        queue = ChannelTaskQueue(storage_path=tmp_path / "channel_queue.db")
        settings = ChatSettings(queue)
        run_calls = 0
        orig_run = queue.run

        async def counted_run(fn, /, *args, **kwargs):
            nonlocal run_calls
            run_calls += 1
            return await orig_run(fn, *args, **kwargs)

        monkeypatch.setattr(queue, "run", counted_run)
        try:
            # First read warms the cache with one SQLite thread hop.
            assert await settings.allowed(-2001) is False
            assert run_calls == 1

            # Subsequent reads stay completely off the SQLite worker thread.
            assert await settings.allowed(-2001) is False
            assert await settings.public(-2001) is False
            assert run_calls == 1

            # Write-through updates keep reads hot and consistent.
            assert await settings.change(-2001, "allowed", True) is True
            assert await settings.change(-2001, "public", True) is True
            assert run_calls == 3
            assert await settings.allowed(-2001) is True
            assert await settings.public(-2001) is True
            assert settings.allowed_chats() == [-2001]
            assert settings.allowed_count() == 1
            assert settings.public_count() == 1
            assert run_calls == 3

            # Revoking updates the cache immediately and marks revoked.
            assert await settings.change(-2001, "allowed", False) is True
            assert run_calls == 4
            assert await settings.allowed(-2001) is False
            assert settings.revoked(-2001, "allowed") is True
            assert await settings.public(-2001) is True
            assert run_calls == 4
        finally:
            await orig_run(queue.close)

    asyncio.run(exercise())


def test_cache_invalidates_across_corrupt_reset(tmp_path: Path):
    path = tmp_path / "channel_queue.db"
    path.write_bytes(b"corrupt")
    queue = ChannelTaskQueue(storage_path=path)
    settings = ChatSettings(queue)
    try:
        assert settings.is_allowed(-2001) is False
        assert queue.reset_corrupt_persistence() == (True, "reset")
        assert settings.allow(-2001) is True
        assert settings.is_allowed(-2001) is True
    finally:
        queue.close()


def test_rate_limiter_sweeps_expired_keys_and_enforces_max_keys():
    limiter = SlidingWindowRateLimiter(limit=2, window_seconds=10.0, max_keys=3)
    assert limiter.allow("a", now=0.0) is True
    assert limiter.allow("a", now=1.0) is True
    assert limiter.allow("a", now=2.0) is False
    assert limiter.retry_after("a", now=2.0) == pytest.approx(8.0)

    # Active keys are bounded by max_keys; oldest inactive key is evicted.
    assert limiter.allow("b", now=3.0) is True
    assert limiter.allow("c", now=4.0) is True
    assert len(limiter._events) == 3
    assert limiter.allow("d", now=5.0) is True
    assert len(limiter._events) == 3
    assert "a" not in limiter._events

    # Advancing past the window sweeps all expired keys lazily.
    assert limiter.allow("e", now=20.0) is True
    assert list(limiter._events) == ["e"]

    # retry_after cleans up expired keys without leaking them.
    assert limiter.retry_after("e", now=35.0) == 0.0
    assert limiter._events == {}
