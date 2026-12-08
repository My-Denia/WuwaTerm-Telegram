"""Verify two wheel artifacts, then install both with the locked runtime dependencies."""
from __future__ import annotations

from pathlib import Path
import subprocess
import sys

from core_lock import ROOT, LockError
from verify_wheels import parse_args, parser, verify


def main() -> None:
    p = parser(__doc__)
    p.add_argument("--requirements", type=Path, default=ROOT / "requirements.lock")
    args = parse_args(p=p)
    try:
        verify(args)
        if not args.requirements.is_file():
            raise LockError(f"missing dependency lock: {args.requirements}")
    except LockError as exc:
        raise SystemExit(str(exc)) from exc
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--no-deps", str(args.core), str(args.telegram)],
        check=True,
    )
    subprocess.run(
        [sys.executable, "-m", "pip", "install", "--no-deps", "--require-hashes", "-r", str(args.requirements)],
        check=True,
    )


if __name__ == "__main__":
    main()
