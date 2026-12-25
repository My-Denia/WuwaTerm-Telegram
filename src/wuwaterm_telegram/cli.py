"""Standalone Telegram bot command."""

from __future__ import annotations

import argparse
import os
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="wuwaterm-telegram")
    parser.add_argument(
        "--db",
        default=os.getenv("WUWATERM_DB_PATH", "").strip() or "data/terms.db",
        help="legacy state location anchor for migrating adjacent bot files (no database is read)",
    )
    args = parser.parse_args(argv)
    from .bot import BotConfigError, run_bot

    try:
        run_bot(Path(args.db))
    except BotConfigError as exc:
        parser.exit(2, f"{parser.prog}: {exc}\n")
    return 0
