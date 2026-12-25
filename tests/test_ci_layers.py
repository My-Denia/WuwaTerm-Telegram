"""The route and the gate that decide what a pull request runs.

These are the parts of the layering that are worth failing on: a change routed
to a layer that does not exercise it, and a gate that accepts a missing layer.
"""
from __future__ import annotations

import json
import shlex
from pathlib import Path
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import ci_gate  # noqa: E402
import ci_route  # noqa: E402

CI = ROOT / ".github" / "workflows" / "ci.yml"


def test_documentation_skips_the_suite_and_the_build() -> None:
    for path in ("README.md", "PROVENANCE.md", "docs/dependency-audit.md", "assets/icon.svg", "LICENSE"):
        assert ci_route.decide([path], "pull_request")[0] == "docs", path


def test_the_adapter_and_its_tests_run_the_suite() -> None:
    for path in ("src/wuwaterm_telegram/telegram_text.py", "src/wuwaterm_telegram/channel.py",
                 "src/wuwaterm_telegram/review_format.py", "tests/test_bot.py",
                 "tests/isolation/sitecustomize.py"):
        assert ci_route.decide([path], "pull_request")[0] == "unit", path


def test_packaging_inputs_build_the_package() -> None:
    for path in ("pyproject.toml", "uv.lock", "requirements.lock", "MANIFEST.in", ".dockerignore",
                 "tests/requirements-core.txt", "deploy/Dockerfile", "scripts/ci_route.py",
                 ".github/workflows/ci.yml"):
        route, reason = ci_route.decide([path], "pull_request")
        assert route == "full", path
        assert path in reason, (path, reason)


def test_an_unrouted_path_widens_the_run() -> None:
    route, reason = ci_route.decide(["notes.txt"], "pull_request")
    assert route == "full"
    assert "notes.txt" in reason


def test_mixed_change_takes_the_heaviest_layer() -> None:
    assert ci_route.decide(["README.md", "pyproject.toml"], "pull_request")[0] == "full"
    assert ci_route.decide(["README.md", "tests/test_bot.py"], "pull_request")[0] == "unit"


def test_a_subdirectory_is_not_a_source_file() -> None:
    assert ci_route.decide(["src/wuwaterm_telegram/nested/module.py"], "pull_request")[0] == "full"


@pytest.mark.parametrize("event", ["push", "workflow_call", "workflow_dispatch"])
def test_every_other_event_runs_every_layer(event: str) -> None:
    assert ci_route.decide(["README.md"], event)[0] == "full"


def test_no_changed_paths_runs_every_layer() -> None:
    assert ci_route.decide([], "pull_request")[0] == "full"


def test_the_command_prints_only_the_route() -> None:
    result = subprocess.run([sys.executable, str(ROOT / "scripts" / "ci_route.py"), "--event", "pull_request"],
                            input="README.md\n", capture_output=True, text=True, check=True)
    assert result.stdout == "route=docs\n"


def needs(unit: str, package: str, changes: str = "success") -> dict:
    return {"changes": {"result": changes}, "unit": {"result": unit},
            "package": {"result": package}}


@pytest.mark.parametrize("route,matrix", [
    ("docs", ("skipped", "skipped")),
    ("unit", ("success", "skipped")),
    ("full", ("skipped", "success")),
])
def test_the_gate_accepts_exactly_the_routed_layers(route: str, matrix: tuple[str, str]) -> None:
    assert ci_gate.problems(route, ci_gate.results(needs(*matrix))) == []


@pytest.mark.parametrize("route,matrix", [
    # A layer the route needed did not run.
    ("unit", ("skipped", "skipped")),
    ("full", ("success", "skipped")),
    # A layer failed or was cancelled.
    ("unit", ("failure", "skipped")),
    ("full", ("skipped", "cancelled")),
    # The route is missing, so nothing was required at all.
    ("", ("skipped", "skipped")),
])
def test_the_gate_rejects_anything_else(route: str, matrix: tuple[str, str]) -> None:
    assert ci_gate.problems(route, ci_gate.results(needs(*matrix))) != []


def test_the_gate_rejects_a_job_its_matrix_does_not_name() -> None:
    """A job added to the gate's needs must get a row here, or it is judged by nothing."""
    found = ci_gate.results(needs("success", "skipped"))
    found["integration"] = "success"
    assert ci_gate.problems("unit", found) == ["integration is not part of route 'unit'"]


def test_the_gate_fails_its_run_on_a_wrong_matrix() -> None:
    with pytest.raises(SystemExit) as error:
        ci_gate.main(["--route", "unit", "--needs", json.dumps(needs("skipped", "success"))])
    assert "unit was skipped, expected success" in str(error.value)


def test_the_gate_runs_clean_on_the_matching_matrix() -> None:
    assert ci_gate.main(["--route", "unit", "--needs", json.dumps(needs("success", "skipped"))]) == 0


def test_the_light_layer_installs_the_project_before_pip_check() -> None:
    """`importlib.metadata.version("wuwaterm-telegram")` and the startup probe
    read the installed distribution, so the source tree alone is not enough.

    Only non-comment lines count: commenting the install out must fail here,
    not pass on the substring it leaves behind.
    """
    text = CI.read_text(encoding="utf-8")
    unit = text[text.index("  unit:\n"):text.index("  package:\n")]
    lines = [
        line.strip()
        for line in unit.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]

    def tokens(line: str) -> list[str]:
        try:
            return shlex.split(line)
        except ValueError:
            return []

    token_lines = [tokens(line) for line in lines]
    installs_project = [
        index
        for index, parts in enumerate(token_lines)
        if "pip" in parts and "install" in parts and parts[-1:] == ["."] and "--no-deps" in parts
    ]
    pip_checks = [
        index
        for index, parts in enumerate(token_lines)
        if "pip" in parts and parts[-1:] == ["check"]
    ]
    assert installs_project, "no executable pip-install of the project in the unit job"
    assert pip_checks and installs_project[0] < pip_checks[0]
