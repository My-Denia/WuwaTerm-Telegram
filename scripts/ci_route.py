"""Choose the CI layers a change needs from the paths it touches.

`route=docs` skips the suite, the package build and the delivery handoff,
`route=unit` runs the suite from the source tree, and `route=full` also builds
the locked package and hands a real bundle to the pinned Core.

Only a pull request is routed; a push to main and the reusable run release.yml
starts always run every layer. A path outside these sets widens the run to
`full`, because a change that misses its layer costs a rebuild while a change
that skips its layer can hide a break.
"""
from __future__ import annotations

import argparse
from fnmatch import fnmatchcase
import sys

# Documentation cannot change what the product does. PROVENANCE.md and the
# packaged documents travel inside the wheel, but only as data files.
DOCS = ("*.md", "docs/**", "assets/**", "LICENSE")

# Packaging inputs and the files that state what this adapter needs from Core:
# the lock, the resolver inputs, the build and verification scripts, the
# container context, the workflows, and the Core client, compatibility probe,
# review boundary and product identity.
BINDING = (
    "core-lock.json",
    "pyproject.toml",
    "uv.lock",
    "requirements.lock",
    "MANIFEST.in",
    "deploy/**",
    "scripts/**",
    ".github/**",
    "src/wuwaterm_telegram/core_backend.py",
    "src/wuwaterm_telegram/core_compat.py",
    "src/wuwaterm_telegram/operations.py",
    "src/wuwaterm_telegram/review_backend.py",
)

# Everything else the suite exercises: the adapter's own logic and its tests.
SOURCE = ("src/wuwaterm_telegram/*.py", "tests/**")


def matches(path: str, pattern: str) -> bool:
    """Match a repository path against one pattern.

    `**` as a whole segment covers everything below it; otherwise a segment
    matches a segment, so `src/wuwaterm_telegram/*.py` never reaches a
    subdirectory.
    """
    if pattern.endswith("/**"):
        prefix = pattern[:-3]
        return path == prefix or path.startswith(prefix + "/")
    parts, patterns = path.split("/"), pattern.split("/")
    return len(parts) == len(patterns) and all(
        fnmatchcase(part, expected) for part, expected in zip(parts, patterns)
    )


def routed(path: str, patterns: tuple[str, ...]) -> bool:
    return any(matches(path, pattern) for pattern in patterns)


def decide(paths: list[str], event: str) -> tuple[str, str]:
    """Return the route and the reason the log records for it."""
    if event != "pull_request":
        return "full", f"a {event} run is not routed"
    if not paths:
        return "full", "no changed paths to route"
    binding = [path for path in paths if routed(path, BINDING)]
    if binding:
        return "full", "packaging or Core binding: " + ", ".join(sorted(binding)[:5])
    rest = [path for path in paths if not routed(path, DOCS)]
    if not rest:
        return "docs", f"{len(paths)} documentation paths"
    unknown = [path for path in rest if not routed(path, SOURCE)]
    if unknown:
        return "full", "unrouted: " + ", ".join(sorted(unknown)[:5])
    return "unit", f"{len(rest)} source or test paths, {len(paths) - len(rest)} documentation paths"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--event", required=True, help="the workflow event name")
    args = p.parse_args(argv)
    paths = [line.strip() for line in sys.stdin if line.strip()]
    route, reason = decide(paths, args.event)
    print(f"route={route}")
    print(f"ci_route: {reason}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
