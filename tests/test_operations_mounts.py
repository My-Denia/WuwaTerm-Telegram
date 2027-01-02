"""Mounted planning follows container paths, including nested bind mounts."""
from __future__ import annotations

import json
import os
from pathlib import Path
import stat

import pytest

from wuwaterm_telegram.operations import OperationsError, state_plan


pytestmark = pytest.mark.usefixtures("core_url")


def mount(container, host, read_only=False):
    return json.dumps({"container": str(container), "host": str(host), "read_only": read_only})


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch):
    for name in ("WUWATERM_STATE_DIR", "WUWATERM_CHANNEL_QUEUE_PATH"):
        monkeypatch.delenv(name, raising=False)


def fixture(base):
    data, outer, inner = (base / name for name in ("data", "outer", "inner"))
    for path in (data, outer, inner):
        path.mkdir(parents=True)
    decoy = outer / "nested"
    decoy.mkdir()
    (decoy / "channel_queue.db").write_text("hidden decoy", encoding="utf-8")
    decoy.chmod(0o555)
    return data, outer, inner


def snapshot(base):
    result = {}
    for path in [base, *sorted(base.rglob("*"))]:
        info = path.lstat()
        row = [
            info.st_dev, info.st_ino, info.st_mode, info.st_uid, info.st_gid,
            info.st_size, info.st_mtime_ns,
        ]
        if stat.S_ISLNK(info.st_mode):
            row.append(os.readlink(path))
        elif stat.S_ISREG(info.st_mode):
            row.append(path.read_bytes())
        elif stat.S_ISDIR(info.st_mode):
            row.append(sorted(item.name for item in path.iterdir()))
        result[str(path.relative_to(base))] = row
    return result


def test_direct_nested_read_only_rejected_despite_writable_outer(monkeypatch, tmp_path):
    data, outer, inner = fixture(tmp_path)
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/state/nested/channel_queue.db")
    mounts = [
        mount("/app/data", data, True),
        mount("/app/state", outer),
        mount("/app/state/nested", inner, True),
    ]
    before = snapshot(tmp_path)
    with pytest.raises(OperationsError, match="target is mounted read-only"):
        state_plan(Path("/app/data/terms.db"), mounts)
    assert snapshot(tmp_path) == before


def test_direct_nested_writable_overrides_read_only_outer(monkeypatch, tmp_path):
    data, outer, inner = fixture(tmp_path)
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/state/nested/channel_queue.db")
    mounts = [
        mount("/app/data", data, True),
        mount("/app/state", outer, True),
        mount("/app/state/nested", inner),
    ]
    before = snapshot(tmp_path)
    result = state_plan(Path("/app/data/terms.db"), mounts)
    assert result["mapped_database"] == str(inner / "channel_queue.db")
    assert snapshot(tmp_path) == before


@pytest.mark.parametrize("nested_ro", [True, False])
@pytest.mark.parametrize("link", ["../nested/target.db", "../nested/deep/../../safe.db"])
def test_cross_mount_link_and_return_rejected_before_hidden_backing(monkeypatch, tmp_path, nested_ro, link):
    data, outer, inner = fixture(tmp_path)
    entry = outer / "entry"
    entry.mkdir()
    (entry / "link.db").symlink_to(link)
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/state/entry/link.db")
    mounts = [
        mount("/app/data", data, True),
        mount("/app/state", outer),
        mount("/app/state/nested", inner, nested_ro),
    ]
    before = snapshot(tmp_path)
    with pytest.raises(OperationsError, match="unsupported mount traversal"):
        state_plan(Path("/app/data/terms.db"), mounts)
    assert snapshot(tmp_path) == before


def test_missing_tail_does_not_hide_later_mount_crossing(monkeypatch, tmp_path):
    data, outer, inner = fixture(tmp_path)
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/state/missing/../nested/target.db")
    mounts = [
        mount("/app/data", data, True),
        mount("/app/state", outer),
        mount("/app/state/nested", inner),
    ]
    before = snapshot(tmp_path)
    with pytest.raises(OperationsError, match="unsupported mount traversal"):
        state_plan(Path("/app/data/terms.db"), mounts)
    assert snapshot(tmp_path) == before


@pytest.mark.parametrize(
    ("link", "target"),
    [
        ("real/sub", "/app/state/link/../stored.db"),
        ("/app/state/real", "/app/state/link/stored.db"),
    ],
)
def test_same_mount_links_and_dotdot_use_container_namespace(monkeypatch, tmp_path, link, target):
    data, outer, inner = fixture(tmp_path)
    (outer / "real" / "sub").mkdir(parents=True)
    (outer / "link").symlink_to(link, target_is_directory=True)
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", target)
    mounts = [
        mount("/app/data", data, True),
        mount("/app/state", outer),
        mount("/app/state/nested", inner),
    ]
    before = snapshot(tmp_path)
    result = state_plan(Path("/app/data/terms.db"), mounts)
    assert result["mapped_database"] == str(outer / "real" / "stored.db")
    assert snapshot(tmp_path) == before


def test_overlapping_host_roots_do_not_infer_container_mount(monkeypatch, tmp_path):
    data, shared = tmp_path / "data", tmp_path / "shared"
    data.mkdir()
    shared.mkdir()
    mounts = [
        mount("/app/data", data, True),
        mount("/app/rw", shared),
        mount("/app/ro", shared, True),
    ]
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/rw/channel_queue.db")
    before = snapshot(tmp_path)
    result = state_plan(Path("/app/data/terms.db"), mounts)
    assert result["mapped_database"] == str(shared / "channel_queue.db")
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/ro/channel_queue.db")
    with pytest.raises(OperationsError, match="target is mounted read-only"):
        state_plan(Path("/app/data/terms.db"), mounts)
    assert snapshot(tmp_path) == before


def test_nested_mount_behind_unestablished_parent_alias_rejected(monkeypatch, tmp_path):
    data, outer, inner = fixture(tmp_path)
    (outer / "real").mkdir()
    (outer / "alias").symlink_to("real", target_is_directory=True)
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/state/alias/nested/channel_queue.db")
    mounts = [
        mount("/app/data", data, True),
        mount("/app/state", outer),
        mount("/app/state/alias/nested", inner),
    ]
    before = snapshot(tmp_path)
    with pytest.raises(OperationsError, match="unsupported mount traversal"):
        state_plan(Path("/app/data/terms.db"), mounts)
    assert snapshot(tmp_path) == before


def test_cli_reports_static_unsupported_reason_without_paths(monkeypatch, tmp_path):
    from test_operations import run_ops

    data, outer, inner = fixture(tmp_path)
    (outer / "link").symlink_to("nested/target.db")
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/state/link")
    result = run_ops(
        "state-plan", "--db", "/app/data/terms.db",
        "--mount", mount("/app/data", data, True),
        "--mount", mount("/app/state", outer),
        "--mount", mount("/app/state/nested", inner),
    )
    assert result.returncode == 1
    assert "unsupported mount traversal" in result.stderr
    assert str(tmp_path) not in result.stderr
    assert "/app/state" not in result.stderr


def test_overlapping_host_backings_do_not_establish_cross_mount_links(monkeypatch, tmp_path):
    data, shared = tmp_path / "data", tmp_path / "shared"
    data.mkdir()
    (shared / "child").mkdir(parents=True)
    (shared / "link.db").symlink_to("/app/inner/target.db")
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/outer/link.db")
    mounts = [
        mount("/app/data", data, True),
        mount("/app/outer", shared),
        mount("/app/inner", shared / "child"),
    ]
    before = snapshot(tmp_path)
    with pytest.raises(OperationsError, match="unsupported mount traversal"):
        state_plan(Path("/app/data/terms.db"), mounts)
    assert snapshot(tmp_path) == before


def test_symlink_loop_has_static_unsupported_reason(monkeypatch, tmp_path):
    data, outer, inner = fixture(tmp_path)
    (outer / "cycle-a").symlink_to("cycle-b")
    (outer / "cycle-b").symlink_to("cycle-a")
    monkeypatch.setenv("WUWATERM_CHANNEL_QUEUE_PATH", "/app/state/cycle-a")
    mounts = [
        mount("/app/data", data, True),
        mount("/app/state", outer),
        mount("/app/state/nested", inner),
    ]
    before = snapshot(tmp_path)
    with pytest.raises(OperationsError, match="unsupported mount traversal"):
        state_plan(Path("/app/data/terms.db"), mounts)
    assert snapshot(tmp_path) == before
