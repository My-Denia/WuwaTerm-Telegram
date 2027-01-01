"""Atomic publication for legacy queue export and upgrade archives."""
from contextlib import contextmanager, suppress
import os
from pathlib import Path
from tempfile import NamedTemporaryFile


def has_migration_archive(target: Path) -> bool:
    return any(target.parent.glob(target.name + ".migrated.*.bak"))


@contextmanager
def staged_text(path: Path):
    """Publish only after a successful file sync. Callers handle directory durability."""
    file = NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.", delete=False
    )
    try:
        with file:
            yield file
            file.flush()
            os.fsync(file.fileno())
        os.replace(file.name, path)
    except BaseException:
        with suppress(OSError):
            os.unlink(file.name)
        raise


def sync_parent(path: Path) -> None:
    if os.name == "nt":
        return
    fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
