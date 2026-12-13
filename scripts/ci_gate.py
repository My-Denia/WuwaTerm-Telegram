"""Require exactly the CI layers the route asked for.

`changes` names a route; this gate is the single check to require on a pull
request and the last job of the reusable run release.yml starts. A layer the
route wanted has to be `success`, a layer it skipped has to be `skipped`: a job
moved between routes without updating this matrix fails here instead of passing
with a gap, and a cancelled or failed layer fails here too.
"""
from __future__ import annotations

import argparse
import json

EXPECTED = {
    "docs": {"changes": "success", "unit": "skipped", "package": "skipped", "delivery-handoff": "skipped"},
    "unit": {"changes": "success", "unit": "success", "package": "skipped", "delivery-handoff": "skipped"},
    "full": {"changes": "success", "unit": "skipped", "package": "success", "delivery-handoff": "success"},
}


def results(needs: dict) -> dict[str, str]:
    """Read the gate job's `toJSON(needs)` matrix down to one result per job."""
    if not isinstance(needs, dict):
        raise ValueError("needs is not a job matrix")
    found = {}
    for name, info in needs.items():
        if not isinstance(info, dict) or "result" not in info:
            raise ValueError("needs entry has no result")
        found[str(name)] = str(info["result"])
    return found


def problems(route: str, results: dict[str, str]) -> list[str]:
    expected = EXPECTED.get(route)
    if expected is None:
        return [f"no route to require: {route!r}"]
    return [
        f"{name} was {results.get(name, 'missing')}, expected {wanted}"
        for name, wanted in expected.items()
        if results.get(name) != wanted
    ] + [
        # A job added to the gate's needs without a row here would otherwise be
        # judged by nothing at all.
        f"{name} is not part of route {route!r}" for name in sorted(set(results) - set(expected))
    ]


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--route", required=True)
    p.add_argument("--needs", required=True, help="toJSON(needs) from the gate job")
    args = p.parse_args(argv)
    try:
        found = results(json.loads(args.needs))
    except ValueError as exc:
        raise SystemExit("ci_gate: " + str(exc)) from exc
    for name in sorted(EXPECTED[args.route] if args.route in EXPECTED else found):
        print(f"{name}: {found.get(name, 'missing')} (route {args.route or 'none'})")
    bad = problems(args.route, found)
    if bad:
        raise SystemExit("ci gate: " + "; ".join(bad))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
