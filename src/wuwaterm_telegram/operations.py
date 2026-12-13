"""Offline product identity and read-only planning for Telegram state files."""

from __future__ import annotations

import argparse
from collections import deque
from dataclasses import dataclass
import hashlib
from importlib import metadata
import json
import os
from pathlib import Path
import re
import stat
import sys

from .core_compat import CoreCompatibilityError, installed_core_version
from .state_paths import state_paths


_KINDS = {
    "chat-settings": ("chat_settings.json", "WUWATERM_SETTINGS_PATH"),
    "channel-replies": ("channel_replies.json", "WUWATERM_CHANNEL_REPLY_INDEX_PATH"),
}
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_REVISION = re.compile(r"[0-9a-f]{40}\Z")


class OperationsError(ValueError):
    """The identity or requested state plan cannot be established safely."""


def _digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _filename(value: object) -> str:
    if not isinstance(value, str) or not value or Path(value).name != value or "\\" in value:
        raise OperationsError("invalid wheel filename")
    return value


def _artifacts(root: Path, core_version: str) -> dict[str, str] | None:
    lock_path = root / "core-lock.json"
    wheels = root / "wheels"
    if not lock_path.exists() and not wheels.exists():
        return None
    lock_bytes = lock_path.read_bytes()
    lock = json.loads(lock_bytes)
    if (not isinstance(lock, dict) or lock.get("schema") != 2
            or lock.get("repository") != "My-Denia/WuwaTerm"):
        raise OperationsError("invalid Core lock")
    core_sha = lock.get("sha256")
    core_name = _filename(lock.get("filename"))
    if not isinstance(core_sha, str) or not _SHA256.fullmatch(core_sha):
        raise OperationsError("invalid Core wheel digest")
    listed_core = _filename((wheels / "core.filename").read_text(encoding="ascii").strip())
    telegram_name = _filename((wheels / "telegram.filename").read_text(encoding="ascii").strip())
    telegram_sha = (wheels / "telegram.sha256").read_text(encoding="ascii").strip()
    if not _SHA256.fullmatch(telegram_sha):
        raise OperationsError("invalid Telegram wheel digest")
    if (
        listed_core != core_name
        or core_name != f"wuwaterm-{core_version}-py3-none-any.whl"
        or _digest(wheels / core_name) != core_sha
        or _digest(wheels / telegram_name) != telegram_sha
        or lock.get("version") != core_version
    ):
        raise OperationsError("artifact, installed Core version, or supplied lock mismatch")
    producer = lock.get("kind")
    source = lock.get("checkout_sha") if producer == "github-actions-artifact" else (
        lock.get("source_commit") if producer == "github-release" else None
    )
    if not isinstance(source, str) or not _REVISION.fullmatch(source):
        raise OperationsError("invalid Core source identity in lock")
    artifacts = {
        "core_lock_sha256": hashlib.sha256(lock_bytes).hexdigest(),
        "core_wheel_sha256": core_sha,
        "telegram_wheel_sha256": telegram_sha,
        "core_producer_kind": producer,
        "core_source_revision_claim": source,
    }
    # The native kernel wheel is bound only when the image carries its listing;
    # a listing the lock does not pin is an artifact mismatch, not a detail.
    native_listing = wheels / "native.filename"
    if native_listing.exists() or "native_kernel" in lock:
        if not native_listing.exists():
            raise OperationsError("missing native kernel listing for pinned native kernel")
        native = lock.get("native_kernel")
        if not isinstance(native, dict):
            raise OperationsError("native kernel listing without a pinned native kernel")
        native_name = _filename(native.get("filename"))
        native_sha = native.get("sha256")
        if not isinstance(native_sha, str) or not _SHA256.fullmatch(native_sha):
            raise OperationsError("invalid native kernel wheel digest")
        listed_native = _filename(native_listing.read_text(encoding="ascii").strip())
        if listed_native != native_name or _digest(wheels / native_name) != native_sha:
            raise OperationsError("native kernel artifact mismatch")
        artifacts["native_kernel_wheel_sha256"] = native_sha
    return artifacts


def identity(root: Path = Path("/app")) -> dict[str, object]:
    """Describe installed versions and available, locally checked build inputs.

    A revision passed to the image build is a claim. It is not evidence that
    the wheel was built from that commit or that a running bot is ready.
    """
    telegram_version = metadata.version("wuwaterm-telegram")
    core_version = installed_core_version()
    source_file = root / ".build-revision"
    revision = source_file.read_text(encoding="ascii").strip() if source_file.exists() else ""
    if revision and not _REVISION.fullmatch(revision):
        raise OperationsError("invalid build revision")
    return {
        "telegram_version": telegram_version,
        "core_version": core_version,
        "source_revision_claim": revision or None,
        "artifacts_matching_supplied_records": _artifacts(root, core_version),
    }


def _mounts(values: list[str]) -> list[tuple[Path, Path, bool]]:
    mounts = []
    seen = set()
    for value in values:
        item = json.loads(value)
        if (
            not isinstance(item, dict)
            or set(item) != {"container", "host", "read_only"}
            or not isinstance(item["container"], str)
            or not isinstance(item["host"], str)
            or not isinstance(item["read_only"], bool)
        ):
            raise OperationsError("invalid mount description")
        container = Path(item["container"])
        host = Path(item["host"])
        if (
            not container.is_absolute() or not host.is_absolute()
            or ".." in container.parts or ".." in host.parts
            or container in seen or not host.is_dir()
        ):
            raise OperationsError("invalid or duplicate mount")
        seen.add(container)
        mounts.append((container, host.resolve(strict=True), item["read_only"]))
    return sorted(mounts, key=lambda item: len(item[0].parts), reverse=True)


_Mount = tuple[Path, Path, bool]


@dataclass(frozen=True)
class _MappedPath:
    container: Path
    host: Path
    mount: _Mount


@dataclass(frozen=True)
class _ResolvedPath:
    entry: _MappedPath
    referent: _MappedPath


class _MountResolver:
    """Inspect one declared mount at a time in the container namespace."""

    def __init__(self, mounts: list[_Mount]) -> None:
        self.mounts = mounts  # longest container prefix first

    def _mount_for(self, path: Path) -> _Mount | None:
        return next((mount for mount in self.mounts if path.is_relative_to(mount[0])), None)

    def _resolve(self, path: Path, *, follow_leaf: bool) -> _MappedPath:
        absolute = path if path.is_absolute() else Path.cwd() / path
        mount = self._mount_for(absolute)
        if mount is None:
            raise OperationsError("state path has no supplied mount")
        container, host, _read_only = mount
        # A direct nested mapping is usable only when its declared parent is
        # reached without an unestablished alias in an enclosing mount.
        enclosing = self._mount_for(container.parent)
        if enclosing is not None and enclosing != mount:
            parent = self._resolve(container.parent, follow_leaf=True)
            if parent.container != container.parent or not parent.host.is_dir():
                raise OperationsError("unsupported mount traversal")
        pending = deque(absolute.relative_to(container).parts)
        current = container
        links = 0
        while pending:
            component = pending.popleft()
            candidate = current.parent if component == ".." else current / component
            # Check before lstat/readlink: an outer backing tree may contain a
            # completely different entry hidden by a nested container mount.
            if self._mount_for(candidate) != mount:
                raise OperationsError("unsupported mount traversal")
            current = candidate
            if component == ".." or (not pending and not follow_leaf):
                continue
            inspection = host / current.relative_to(container)
            try:
                info = inspection.lstat()
            except FileNotFoundError:
                # A later component may still cross a nested mount.
                continue
            if not stat.S_ISLNK(info.st_mode):
                continue
            links += 1
            if links > 40:
                raise OperationsError("unsupported mount traversal")
            link = Path(os.readlink(inspection))
            if link.is_absolute():
                try:
                    parts = link.relative_to(container).parts
                except ValueError:
                    raise OperationsError("unsupported mount traversal") from None
                current = container
            else:
                parts = link.parts
                current = current.parent
            pending.extendleft(reversed(parts))
        return _MappedPath(current, host / current.relative_to(container), mount)

    def entry(self, path: Path) -> _MappedPath:
        return self._resolve(path, follow_leaf=False)

    def resolve(self, path: Path) -> _ResolvedPath:
        entry = self.entry(path)
        return _ResolvedPath(entry, self._resolve(entry.container, follow_leaf=True))


def _can_access(path: Path, mode: int) -> bool:
    options = {"effective_ids": True} if os.access in os.supports_effective_ids else {}
    return os.access(path, mode, **options)


def _preflight_target(kind: str, entry: Path, resolved: Path, lock: Path | None = None) -> None:
    """Check metadata/access for the operations this state kind will perform."""
    try:
        info = resolved.stat()
    except FileNotFoundError:
        info = None
    if info is not None and (not stat.S_ISREG(info.st_mode) or not _can_access(resolved, os.R_OK)):
        raise OperationsError("existing state target is not readable")

    # ChatSettings resolves its leaf in __init__; the reply index keeps its
    # original leaf for os.replace while following that leaf for reading.
    destination = resolved if kind == "chat-settings" else entry
    parent = destination.parent
    try:
        parent_info = parent.stat()
    except FileNotFoundError:
        ancestor = parent
        while True:
            ancestor = ancestor.parent
            try:
                ancestor_info = ancestor.stat()
                break
            except FileNotFoundError:
                continue
        if not stat.S_ISDIR(ancestor_info.st_mode) or not _can_access(ancestor, os.W_OK | os.X_OK):
            raise OperationsError("state parent cannot be created")
    else:
        if not stat.S_ISDIR(parent_info.st_mode) or not _can_access(parent, os.R_OK | os.W_OK | os.X_OK):
            raise OperationsError("state parent is not accessible")
        if os.name == "posix" and parent_info.st_mode & stat.S_ISVTX:
            try:
                entry_info = destination.lstat()
            except FileNotFoundError:
                entry_info = None
            uid = os.geteuid()
            if entry_info is not None and uid not in (0, parent_info.st_uid, entry_info.st_uid):
                raise OperationsError("sticky directory prevents replacing state entry")

    if kind == "chat-settings":
        assert lock is not None
        try:
            lock_info = lock.lstat()
        except FileNotFoundError:
            lock_info = None
        if lock_info is not None and (not stat.S_ISREG(lock_info.st_mode)
                                      or not _can_access(lock, os.R_OK | os.W_OK)):
            raise OperationsError("state lock is not readable and writable")


def state_plan(db_path: Path, mount_args: list[str]) -> dict[str, object]:
    mounts = _mounts(mount_args)
    resolver = _MountResolver(mounts) if mounts else None
    plans = {}
    for kind, (filename, variable) in _KINDS.items():
        paths = state_paths(
            db_path,
            filename=filename,
            explicit_path=os.getenv(variable, "").strip() or None,
            state_dir=os.getenv("WUWATERM_STATE_DIR", "").strip() or None,
            resolve=(lambda path: resolver.resolve(path).referent.container) if resolver else None,
        )
        target = paths.effective
        legacy = paths.legacy
        if resolver:
            mapped = resolver.resolve(target)
            destination = mapped.referent if kind == "chat-settings" else mapped.entry
            if destination.mount[2]:
                raise OperationsError("target is mounted read-only")
            lock = None
            if kind == "chat-settings":
                lock = resolver.entry(destination.container.with_name(destination.container.name + ".lock"))
                if lock.mount[2]:
                    raise OperationsError("target is mounted read-only")
            _preflight_target(kind, mapped.entry.host, mapped.referent.host, lock.host if lock else None)
            host_target = destination.host
            mapped_legacy = (resolver.resolve(legacy).referent
                             if paths.migration_target is not None else None)
            host_legacy = mapped_legacy.host if mapped_legacy else legacy
        else:
            host_target, host_legacy = target, legacy
        action = "none"
        if paths.migration_target is not None and host_legacy.exists():
            if (mapped.referent.host.exists() if resolver else host_target.exists()):
                action = "validate-existing"
            elif ((mapped_legacy.container != mapped.referent.container) if resolver
                  else host_legacy.resolve(strict=False) != host_target.resolve(strict=False)):
                if resolver and mapped.entry.host.is_symlink() and not mapped.referent.host.exists():
                    raise OperationsError("legacy state cannot be copied to a dangling target")
                if mounts and (not host_legacy.is_file() or not _can_access(host_legacy, os.R_OK)):
                    raise OperationsError("legacy state file is not readable")
                action = "copy-if-absent"
        plans[kind] = {
            "effective_path": str(target),
            "legacy_path": str(legacy),
            "migration": action,
            "mapped_target": str(host_target) if mounts else None,
            "mapped_legacy": str(host_legacy) if mounts and paths.migration_target is not None else None,
        }
    return {"database_path": str(db_path), "kinds": plans}


def _max_age(value: str) -> int:
    try:
        age = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("max age must be an integer") from exc
    if not 1 <= age <= 3600:
        raise argparse.ArgumentTypeError("max age must be between 1 and 3600 seconds")
    return age


def health(
    max_age: int = 90,
    *,
    core_mode: str | None = None,
    core_api_url: str | None = None,
    core_api_token: str | None = None,
    timeout_seconds: float = 5.0,
    check_poll: bool | None = None,
    transport=None,
) -> dict[str, object]:
    """Check runtime readiness.

    - In HTTP Core mode (``WUWATERM_CORE_MODE=http``, or ``auto`` with
      ``WUWATERM_CORE_API_URL`` set): probes Core HTTP ``/v1/meta`` (and
      optional ``/v1/capabilities`` / ``/v1/dictionary``) without requiring a
      local ``terms.db`` file. Reports ``poll_checked: false`` unless
      ``WUWATERM_POLL_HEALTH=1`` or ``check_poll=True``, in which case local
      SDK poll health is also verified and ``poll_checked: true`` is reported.
    - In local mode: checks local SDK polling evidence via ``poll_health.health``
      with zero network calls.
    """
    from . import poll_health
    from .core_backend import (
        CoreBackendError,
        probe_http_core_health,
        resolve_core_mode,
    )

    raw_mode = (
        core_mode
        if core_mode is not None
        else (os.getenv("WUWATERM_CORE_MODE", "").strip() or None)
    )
    raw_url = (
        core_api_url
        if core_api_url is not None
        else (os.getenv("WUWATERM_CORE_API_URL", "").strip() or None)
    )
    raw_token = (
        core_api_token
        if core_api_token is not None
        else (os.getenv("WUWATERM_CORE_API_TOKEN", "").strip() or None)
    )
    try:
        _setting, resolved_mode, normalized_url = resolve_core_mode(raw_mode, raw_url)
    except ValueError as exc:
        raise OperationsError(str(exc)) from None

    if resolved_mode == "http":
        assert normalized_url is not None
        try:
            result = probe_http_core_health(
                normalized_url,
                api_token=raw_token,
                timeout_seconds=timeout_seconds,
                transport=transport,
            )
        except CoreBackendError as exc:
            raise OperationsError(str(exc)) from None
        should_check_poll = poll_health.enabled() if check_poll is None else check_poll
        if should_check_poll:
            poll_result = poll_health.health(max_age)
            return {
                **result,
                "poll_checked": True,
                "pid": poll_result["pid"],
                "age_seconds": poll_result["age_seconds"],
            }
        return {
            **result,
            "poll_checked": False,
        }

    return poll_health.health(max_age)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    identity_parser = commands.add_parser("identity", help="report offline installed/build identity")
    identity_parser.add_argument("--artifact-root", type=Path, default=Path("/app"))
    health_parser = commands.add_parser(
        "health",
        help="check Core HTTP readiness (HTTP mode) and/or recent SDK polling",
    )
    health_parser.add_argument("--max-age", type=_max_age, default=90, metavar="SECONDS")
    plan_parser = commands.add_parser("state-plan", help="plan state paths without writes")
    plan_parser.add_argument("--db", type=Path, required=True)
    plan_parser.add_argument(
        "--mount", action="append", default=[], metavar="JSON",
        help='mapping as JSON: {"container":"/app/state","host":"/srv/state","read_only":false}',
    )
    args = parser.parse_args(argv)
    try:
        if args.command == "identity":
            result = identity(args.artifact_root)
        elif args.command == "health":
            result = health(args.max_age)
        else:
            result = state_plan(args.db, args.mount)
    except OperationsError as exc:
        print(f"could not determine {args.command}: {exc}", file=sys.stderr)
        return 1
    except (CoreCompatibilityError, OSError, UnicodeError, ValueError, metadata.PackageNotFoundError) as exc:
        print(f"could not determine {args.command}: {type(exc).__name__}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
