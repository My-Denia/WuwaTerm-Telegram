"""Print the Core and Telegram versions a CI run binds together.

CI runs this in `package` and in `delivery-handoff`, so the record of a green
run names the exact cross-repository pair it verified: the Core release tag and
source commit from `core-lock.json`, plus the Telegram commit and version. The
commit is taken from the run, so a record can never describe a different
checkout than the one the job built.
"""
from __future__ import annotations

import argparse
from pathlib import Path
import tomllib

from core_lock import HEX40, ROOT, load_lock


def binding(commit: str) -> dict[str, str]:
    if not HEX40.fullmatch(commit):
        raise SystemExit("ci_binding: the commit must be a full lowercase SHA")
    lock = load_lock(ROOT / "core-lock.json")
    version = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]
    return {
        "core_tag": lock["tag"],
        "core_source_commit": lock["source_commit"],
        "telegram_commit": commit,
        "telegram_version": version,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("commit", help="the commit this run checks out and verifies")
    p.add_argument("--summary", type=Path, help="append the record to this step summary file")
    args = p.parse_args(argv)
    record = binding(args.commit.strip())
    print(" ".join(f"{name}={value}" for name, value in record.items()))
    if args.summary is not None:
        with args.summary.open("a", encoding="utf-8") as summary:
            summary.write(
                "**Verified version binding:** Core " + record["core_tag"]
                + " at `" + record["core_source_commit"] + "`, Telegram "
                + record["telegram_version"] + " at `" + record["telegram_commit"] + "`\n"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
