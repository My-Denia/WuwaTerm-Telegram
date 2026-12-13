"""Read the reviewed Core artifact lock; never infer an artifact from 'latest'."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REPOSITORY = "My-Denia/WuwaTerm"
HEX40 = re.compile(r"[0-9a-f]{40}\Z")
HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_SPEC_CLAUSE_RE = re.compile(r"^(==|>=|<=|>|<)([0-9]+(?:\.[0-9]+)*(?:\.post[0-9]+)?)\Z")

# The runtime package owns PEP 440 evaluation. Scripts run from the checkout,
# often before the project is installed, so read the implementation from its
# src directory rather than duplicating it here.
sys.path.insert(0, str(ROOT / "src"))
from wuwaterm_telegram.core_compat import is_compatible_core_version  # noqa: E402


class LockError(ValueError):
    pass


def version_satisfies_spec(version: str, spec: str) -> bool:
    """Validate the spec clauses, then evaluate them like the runtime does."""
    clauses = [part.strip() for part in spec.split(",") if part.strip()]
    if not clauses:
        raise LockError("Core dependency specifier must not be empty")
    for clause in clauses:
        if _SPEC_CLAUSE_RE.fullmatch(clause) is None:
            raise LockError(f"unsupported Core version clause: {clause!r}")
    return is_compatible_core_version(version, spec=spec)


def product_core_spec(root: Path = ROOT) -> str:
    """Return the `wuwaterm` dependency version specifier from pyproject.toml."""
    project = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    dependencies = project["project"]["dependencies"]
    specs = [
        s.removeprefix("wuwaterm").strip()
        for s in dependencies
        if re.match(r"^wuwaterm(?:==|>=|<=|>|<)", s)
    ]
    if len(specs) != 1:
        raise LockError("project must specify one wuwaterm Core dependency")
    return specs[0]


def timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise LockError("invalid producer timestamp")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise LockError("invalid producer timestamp") from exc
    if parsed.tzinfo is None:
        raise LockError("producer timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)


def load_lock(path: Path) -> dict:
    try:
        lock = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(lock, dict) or lock.get("schema") != 2:
            raise LockError("unsupported Core lock schema")
        if lock.get("repository") != REPOSITORY:
            raise LockError("unexpected Core repository")
        version = lock.get("version")
        if not isinstance(version, str) or not version_satisfies_spec(version, product_core_spec()):
            raise LockError("locked Core version does not fit the declared Core range")
        if lock.get("filename") != f"wuwaterm-{version}-py3-none-any.whl":
            raise LockError("unexpected Core wheel filename")
        if not isinstance(lock.get("sha256"), str) or not HEX64.fullmatch(lock["sha256"]):
            raise LockError("invalid Core wheel digest")
        if lock.get("kind") == "github-actions-artifact":
            for key in ("repository_id", "workflow_id", "run_id", "run_attempt", "artifact_id", "artifact_bytes"):
                if type(lock.get(key)) is not int or lock[key] < 1:
                    raise LockError(f"invalid {key}")
            for key in ("run_head_sha", "checkout_sha", "checkout_tree"):
                if not isinstance(lock.get(key), str) or not HEX40.fullmatch(lock[key]):
                    raise LockError(f"invalid {key}")
            for key in ("artifact_sha256", "sdist_sha256"):
                if not isinstance(lock.get(key), str) or not HEX64.fullmatch(lock[key]):
                    raise LockError(f"invalid {key}")
            if lock.get("sdist_filename") != f"wuwaterm-{version}.tar.gz":
                raise LockError("unexpected Core source distribution filename")
            for key in ("workflow", "package_workflow"):
                if not isinstance(lock.get(key), str) or not re.fullmatch(
                    r"\.github/workflows/[A-Za-z0-9_.-]+\.ya?ml", lock[key]
                ):
                    raise LockError(f"invalid {key}")
            if lock.get("event") != "pull_request" or lock.get("artifact_name") != "python-package":
                raise LockError("unexpected producer event or artifact name")
            if timestamp(lock.get("expires_at")) <= datetime.now(timezone.utc):
                raise LockError("Core artifact lock has expired")
        elif lock.get("kind") == "github-release":
            if not isinstance(lock.get("source_commit"), str) or not HEX40.fullmatch(lock["source_commit"]):
                raise LockError("invalid Core release source commit")
            tag = lock.get("tag")
            if not isinstance(tag, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", tag):
                raise LockError("invalid Core release tag")
            expected = f"https://github.com/{REPOSITORY}/releases/download/{tag}/{lock['filename']}"
            if lock.get("url") != expected:
                raise LockError("unexpected Core release URL")
            # The release also pins the Linux cp311-abi3 native kernel wheel
            # (Debian Bookworm python:3.11-slim compatible). Its absence or a
            # moved asset stops the build before pip.
            native = lock.get("native_kernel")
            if not isinstance(native, dict) or set(native) != {"version", "filename", "sha256", "url"}:
                raise LockError("invalid native kernel lock")
            native_version = native.get("version")
            if not isinstance(native_version, str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)*", native_version):
                raise LockError("invalid native kernel version")
            if native.get("filename") != f"wuwaterm_text_kernel-{native_version}-cp311-abi3-manylinux_2_34_x86_64.whl":
                raise LockError("unexpected native kernel wheel filename")
            if not isinstance(native.get("sha256"), str) or not HEX64.fullmatch(native["sha256"]):
                raise LockError("invalid native kernel wheel digest")
            if native.get("url") != f"https://github.com/{REPOSITORY}/releases/download/{tag}/{native['filename']}":
                raise LockError("unexpected native kernel release URL")
        else:
            raise LockError("unsupported Core producer kind")
        return lock
    except (OSError, json.JSONDecodeError, KeyError, TypeError) as exc:
        raise LockError("missing or invalid Core artifact lock") from exc
