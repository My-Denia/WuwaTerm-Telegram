"""The route, the gate and the version record that decide what a pull request runs.

These are the parts of the layering that are worth failing on: a change routed
to a layer that does not exercise it, a gate that accepts a missing layer, and a
record that names a different commit than the one the job checked out.
Trust-boundary workflow wiring is asserted in `test_release_handoff.py`.
"""
from __future__ import annotations

import json
import shlex
from pathlib import Path
import subprocess
import sys
import tomllib

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import ci_binding  # noqa: E402
import ci_gate  # noqa: E402
import ci_route  # noqa: E402

LOCK = json.loads((ROOT / "core-lock.json").read_text(encoding="utf-8"))
CI = ROOT / ".github" / "workflows" / "ci.yml"


def test_documentation_skips_the_suite_and_the_build() -> None:
    for path in ("README.md", "PROVENANCE.md", "docs/artifact-verification.md", "assets/icon.svg", "LICENSE"):
        assert ci_route.decide([path], "pull_request")[0] == "docs", path


def test_the_adapter_and_its_tests_run_the_suite() -> None:
    for path in ("src/wuwaterm_telegram/telegram_text.py", "src/wuwaterm_telegram/channel.py",
                 "src/wuwaterm_telegram/review_format.py", "tests/test_bot.py",
                 "tests/isolation/sitecustomize.py"):
        assert ci_route.decide([path], "pull_request")[0] == "unit", path


def test_packaging_and_the_core_binding_build_the_package() -> None:
    for path in ("core-lock.json", "pyproject.toml", "uv.lock", "requirements.lock", "MANIFEST.in",
                 "deploy/Dockerfile", "scripts/fetch_core.py", ".github/workflows/ci.yml",
                 "src/wuwaterm_telegram/core_backend.py", "src/wuwaterm_telegram/core_compat.py",
                 "src/wuwaterm_telegram/operations.py", "src/wuwaterm_telegram/review_backend.py"):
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


def needs(unit: str, package: str, handoff: str, changes: str = "success") -> dict:
    return {"changes": {"result": changes}, "unit": {"result": unit},
            "package": {"result": package}, "delivery-handoff": {"result": handoff}}


@pytest.mark.parametrize("route,matrix", [
    ("docs", ("skipped", "skipped", "skipped")),
    ("unit", ("success", "skipped", "skipped")),
    ("full", ("skipped", "success", "success")),
])
def test_the_gate_accepts_exactly_the_routed_layers(route: str, matrix: tuple[str, str, str]) -> None:
    assert ci_gate.problems(route, ci_gate.results(needs(*matrix))) == []


@pytest.mark.parametrize("route,matrix", [
    # A layer the route needed did not run.
    ("unit", ("skipped", "skipped", "skipped")),
    ("full", ("skipped", "success", "skipped")),
    # A layer failed or was cancelled.
    ("unit", ("failure", "skipped", "skipped")),
    ("full", ("skipped", "cancelled", "success")),
    # The route is missing, so nothing was required at all.
    ("", ("skipped", "skipped", "skipped")),
])
def test_the_gate_rejects_anything_else(route: str, matrix: tuple[str, str, str]) -> None:
    assert ci_gate.problems(route, ci_gate.results(needs(*matrix))) != []


def test_the_gate_rejects_a_job_its_matrix_does_not_name() -> None:
    """A job added to the gate's needs must get a row here, or it is judged by nothing."""
    found = ci_gate.results(needs("success", "skipped", "skipped"))
    found["integration"] = "success"
    assert ci_gate.problems("unit", found) == ["integration is not part of route 'unit'"]


def test_the_gate_fails_its_run_on_a_wrong_matrix() -> None:
    with pytest.raises(SystemExit) as error:
        ci_gate.main(["--route", "unit", "--needs", json.dumps(needs("skipped", "success", "success"))])
    assert "unit was skipped, expected success" in str(error.value)


def test_the_gate_runs_clean_on_the_matching_matrix() -> None:
    assert ci_gate.main(["--route", "unit", "--needs", json.dumps(needs("success", "skipped", "skipped"))]) == 0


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
    # The wheels are named exactly, not globbed into pip.
    assert any(line.startswith('core=("$RUNNER_TEMP"/core-wheel/wuwaterm-*.whl)') for line in lines)
    assert any(line.startswith('native=("$RUNNER_TEMP"/core-wheel/wuwaterm_text_kernel-*.whl)') for line in lines)
    assert 'test "${#core[@]}" -eq 1 && test "${#native[@]}" -eq 1' in lines
    assert any('"${core[0]}" "${native[0]}"' in line for line in lines)



def test_the_record_names_the_locked_core_and_the_checked_out_telegram() -> None:
    commit = "b" * 40
    version = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]["version"]
    assert ci_binding.binding(commit) == {
        "core_tag": LOCK["tag"],
        "core_source_commit": LOCK["source_commit"],
        "telegram_commit": commit,
        "telegram_version": version,
    }


def test_a_record_never_describes_an_unresolved_commit(tmp_path: Path) -> None:
    summary = tmp_path / "summary.md"
    with pytest.raises(SystemExit):
        ci_binding.main(["HEAD", "--summary", str(summary)])
    assert not summary.exists()


def test_the_record_reaches_the_step_summary_and_the_log(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    summary = tmp_path / "summary.md"
    commit = "c" * 40
    assert ci_binding.main([commit, "--summary", str(summary)]) == 0
    printed = capsys.readouterr().out
    recorded = summary.read_text(encoding="utf-8")
    for text in (printed, recorded):
        assert LOCK["tag"] in text
        assert LOCK["source_commit"] in text
        assert commit in text
    assert f"telegram_commit={commit}" in printed
