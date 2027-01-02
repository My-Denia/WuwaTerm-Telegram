"""Offline operations must follow the actual bot's state path rules."""
from __future__ import annotations

import json
import os
from importlib import metadata
from pathlib import Path
import subprocess
import sys

import pytest

from wuwaterm_telegram import bot


pytestmark = pytest.mark.usefixtures("core_url")


@pytest.fixture(autouse=True)
def no_state_overrides(monkeypatch):
    for key in ("WUWATERM_STATE_DIR", "WUWATERM_CHANNEL_QUEUE_PATH"):
        monkeypatch.delenv(key, raising=False)


def run_ops(*args, env=None):
    command = [sys.executable, "-B", "-m", "wuwaterm_telegram.operations", *map(str, args)]
    return subprocess.run(command, env=env or os.environ, capture_output=True, text=True, check=False)


def mount(container, host, read_only=False):
    return json.dumps({"container": str(container), "host": str(host), "read_only": read_only})


def snapshot(paths):
    return {
        str(path): (path.read_bytes(), path.stat().st_ino, path.stat().st_mode, path.stat().st_mtime_ns)
        for path in paths
    }


@pytest.mark.parametrize("case", ["default", "directory", "legacy-explicit", "target-explicit", "custom", "json-suffix"])
def test_plan_matches_runtime_and_does_not_write(monkeypatch, tmp_path, case):
    data = tmp_path / "data"
    data.mkdir()
    db = data / "terms.db"
    db.write_bytes(b"fixture")
    state = tmp_path / "state"
    state.mkdir()
    if case != "default":
        monkeypatch.setenv("WUWATERM_STATE_DIR", str(state))
    if case == "legacy-explicit":
        monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", str(data / "channel_queue.db"))
    elif case == "target-explicit":
        monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", str(state / "channel_queue.db"))
    elif case == "custom":
        monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", str(state / "custom.db"))
    elif case == "json-suffix":
        monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", str(state / "custom.json"))

    before = snapshot([db])
    result = run_ops("state-plan", "--db", db)
    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    expected_db = bot._channel_queue_path(bot.BotConfig.from_env(), db)
    if expected_db.suffix.lower() == ".json":
        expected_db = expected_db.with_suffix(".db")
    assert Path(payload["state_database"]) == expected_db
    assert payload["mapped_database"] is None
    assert snapshot([db]) == before
    assert not list(state.iterdir())


def test_mounted_plan_fails_closed_on_missing_or_readonly_mounts(monkeypatch, tmp_path):
    data, state = tmp_path / "host-data", tmp_path / "host-state"
    data.mkdir()
    state.mkdir()
    monkeypatch.setenv("WUWATERM_STATE_DIR", "/app/state")
    data_mount = mount("/app/data", data, True)
    state_mount = mount("/app/state", state)

    result = run_ops("state-plan", "--db", "/app/data/terms.db", "--mount", data_mount, "--mount", state_mount)
    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload["state_database"] == "/app/state/channel_queue.db"
    assert payload["mapped_database"] == str(state / "channel_queue.db")
    assert not list(state.iterdir())

    read_only_target = run_ops(
        "state-plan", "--db", "/app/data/terms.db",
        "--mount", data_mount, "--mount", mount("/app/state", state, True),
    )
    assert read_only_target.returncode == 1
    assert "target is mounted read-only" in read_only_target.stderr

    state.chmod(0o555)
    try:
        unwritable = run_ops(
            "state-plan", "--db", "/app/data/terms.db",
            "--mount", data_mount, "--mount", state_mount,
        )
        assert unwritable.returncode == 1
    finally:
        state.chmod(0o755)
    assert not list(state.iterdir())


def test_explicit_custom_unmapped_is_rejected(monkeypatch, tmp_path):
    data, state = tmp_path / "data", tmp_path / "state"
    data.mkdir()
    state.mkdir()
    monkeypatch.setenv("WUWATERM_STATE_DIR", "/app/state")
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/outside/custom.db")
    result = run_ops(
        "state-plan", "--db", "/app/data/terms.db",
        "--mount", mount("/app/data", data, True), "--mount", mount("/app/state", state),
    )
    assert result.returncode == 1
    assert "state path has no supplied mount" in result.stderr
    assert not list(state.iterdir())


def test_mapping_escape_through_symlink_is_rejected(monkeypatch, tmp_path):
    data, state, outside = tmp_path / "data", tmp_path / "state", tmp_path / "outside"
    data.mkdir()
    state.mkdir()
    outside.mkdir()
    (state / "escape").symlink_to("../outside", target_is_directory=True)
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/state/escape/channel_queue.db")
    result = run_ops(
        "state-plan", "--db", "/app/data/terms.db",
        "--mount", mount("/app/data", data, True), "--mount", mount("/app/state", state),
    )
    assert result.returncode == 1
    assert "unsupported mount traversal" in result.stderr
    assert not list(outside.iterdir())


def test_installed_identity_has_no_token_or_network_requirement(tmp_path, monkeypatch):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "synthetic-token-never-print")
    result = run_ops("identity", "--artifact-root", tmp_path)
    assert result.returncode == 0, result.stderr
    value = json.loads(result.stdout)
    assert value == {
        "telegram_version": metadata.version("wuwaterm-telegram"),
        "source_revision_claim": None,
    }
    assert "synthetic-token-never-print" not in result.stdout + result.stderr


def test_revision_must_be_valid_and_is_a_claim(tmp_path):
    revision = "a" * 40
    (tmp_path / ".build-revision").write_text(revision, encoding="ascii")
    result = run_ops("identity", "--artifact-root", tmp_path)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["source_revision_claim"] == revision
    (tmp_path / ".build-revision").write_text("not-a-revision", encoding="ascii")
    assert run_ops("identity", "--artifact-root", tmp_path).returncode == 1


def test_state_plan_checks_the_shared_database_mount(monkeypatch, tmp_path):
    data, state = tmp_path / "data", tmp_path / "state"
    data.mkdir()
    state.mkdir()
    monkeypatch.setenv("WUWATERM_STATE_DIR", "/app/state")
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/data/queue.json")
    result = run_ops(
        "state-plan", "--db", "/app/data/terms.db",
        "--mount", mount("/app/data", data, True), "--mount", mount("/app/state", state),
    )
    assert result.returncode == 1
    assert "target is mounted read-only" in result.stderr
    assert not list(data.iterdir()) and not list(state.iterdir())


@pytest.mark.skipif(
    os.name != "posix" or os.geteuid() == 0,
    reason="requires a non-root Linux UID and real POSIX permissions",
)
@pytest.mark.parametrize(
    ("case", "expected"),
    [
        ("writable-dir", True),
        ("unreadable-db", False),
        ("parent-no-write", False),
        ("parent-no-execute", False),
        ("missing-nested-wx-ancestor", True),
    ],
)
def test_mapped_db_access_preflight(monkeypatch, tmp_path, case, expected):
    data, state = tmp_path / "data", tmp_path / "state"
    data.mkdir()
    state.mkdir()
    state_dir = "/app/state/missing/nested" if case == "missing-nested-wx-ancestor" else "/app/state"
    db = state / "channel_queue.db"
    if case == "unreadable-db":
        db.write_bytes(b"db")
        db.chmod(0)
    elif case == "parent-no-write":
        state.chmod(0o500)
    elif case == "parent-no-execute":
        state.chmod(0o600)
    elif case == "missing-nested-wx-ancestor":
        state.chmod(0o300)
    try:
        monkeypatch.setenv("WUWATERM_STATE_DIR", state_dir)
        result = run_ops(
            "state-plan", "--db", "/app/data/terms.db",
            "--mount", mount("/app/data", data, True),
            "--mount", mount("/app/state", state),
        )
        assert (result.returncode == 0) is expected, result.stderr
    finally:
        state.chmod(0o700)
        if db.exists():
            db.chmod(0o600)
