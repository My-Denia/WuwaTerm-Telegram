# Dependency advisory audit

`.github/workflows/dependency-audit.yml` fails a run when the dependency set the
bot container installs carries a critical or high advisory.

`uv.lock` pins the PyPI runtime dependency graph with SHA-256 hashes.
`deploy/Dockerfile` exports it with pinned uv and installs the generated requirements with
`--no-deps` and `--require-hashes` and then the project's own wheel. The audited
object is that pinned runtime set.

## What it audits

The job generates and installs the requirements the same way, runs `pip check` and freezes
the environment. The project itself is not part of the set; at the time of
writing the set is eight pinned packages. The test-only Core pin in
`tests/requirements-core.txt` is not installed into the image and is not audited.

A green audit over a short or empty list is the failure this gate exists to
prevent, so the input is checked before it is trusted: fewer than four pins or
no `python-telegram-bot` fails the run.

`pip-audit`, pinned to `2.10.1`, reads the frozen pins with `--no-deps` from its
own environment, so its own dependencies never join the set being audited.

## What fails it

- A critical or high advisory. The fix is to raise the floor in
  `pyproject.toml` (or `[tool.uv] constraint-dependencies` for a transitive
  dependency), re-lock `uv.lock`, and record why the
  advisory does not apply. Editing the gate to go green is not one.
- A severity that cannot be read. `pip-audit` names advisories but not their
  severity, so the gate reads GitHub's label from the OSV record
  (`database_specific.severity`), asking for a `GHSA-` identifier first and
  collapsing records that share one identifier. An advisory nobody can classify
  is treated as blocking. The lookup runs only for advisories `pip-audit`
  reported, so a clean run makes no request.
- A report that cannot be trusted: missing, empty, truncated or malformed JSON,
  a dependency `pip-audit` could not collect, or a `pip-audit` exit status other
  than `0` or `1` — including `1` with no advisory in the report. This ends at
  exit `2`, because a green result over a set nobody read is not a result.

Medium and low advisories are printed with their advisory IDs and fix versions
and do not fail the run.

## When it runs

Every push to `main`; a pull request that changes one of the resolver or gate
inputs (`pyproject.toml`, `uv.lock`,
`scripts/check_dependency_advisories.py`,
`tests/test_dependency_advisories.py`, or the workflow itself); the weekly
schedule, Tuesdays 03:41 UTC; and manual dispatch. Advisories are published
against versions that never change, so a week without a commit can still turn
the run red.

The job is deliberately not part of `ci.yml`, and it must not be a required
status check. `pull_request.paths` is a workflow-level filter: a pull request
that touches no dependency file never starts this workflow, so requiring the
check would leave that pull request waiting for a status that will never
arrive. Hanging the job off `ci.yml` instead would run the whole full layer
once a week for the schedule, and gate the release flow — which reuses `ci.yml`
— on OSV availability.

## What it does not cover

- The test and build toolchain (`pytest`, `ruff`, `build`); it is not installed
  into the runtime set.
- OS packages in the base image and anything `deploy/Dockerfile` adds outside
  pip.
- Pinned GitHub Actions versions.
- Build-time dependencies: the build backend resolves its own requirements
  while the wheel is built.
- Advisories published after a run; the next weekly run is what picks them up.

## Running it locally

These mirror the workflow's steps. The venv paths and `status` stand in for the
runner's `$RUNNER_TEMP` and `$PIP_AUDIT_STATUS`.

```bash
set -euo pipefail

python -m venv .audit-runtime
python -m venv .audit-tool
.audit-tool/bin/python -m pip install --disable-pip-version-check uv==0.11.3
.audit-tool/bin/uv lock --check
requirements=$(mktemp)
.audit-tool/bin/uv export --locked --format requirements-txt --no-emit-project --output-file "$requirements"
.audit-runtime/bin/python -m pip install --disable-pip-version-check --no-deps --require-hashes -r "$requirements"
rm -f "$requirements"
.audit-runtime/bin/python -m pip check
.audit-runtime/bin/python -m pip freeze > runtime-set.txt
count=$(grep -c '==' runtime-set.txt || true)
echo "resolved ${count} pinned packages"
test "$count" -ge 4
grep -q '^python-telegram-bot==' runtime-set.txt

.audit-tool/bin/python -m pip install --disable-pip-version-check 'pip-audit==2.10.1'
status=0
.audit-tool/bin/python -m pip_audit -r runtime-set.txt \
  --no-deps --strict --progress-spinner off --format json -o pip-audit.json || status=$?
python scripts/check_dependency_advisories.py pip-audit.json --audit-exit "$status"
```

`runtime-set.txt`, `pip-audit.json` and the two venvs are not ignored by git;
remove them when done.

## Reading a failure

The job is `resolved runtime dependencies (critical/high)`. Each blocking
advisory gets an annotation naming the package, the advisory ID and the fix
version. The run keeps `dependency-audit-report-<run_attempt>` — `pip-audit.json`
and `runtime-set.txt` — on success and on failure, so the report
is the evidence for both outcomes. The attempt number is in the name because an
artifact name must be unique within a run: without it, re-running a failed job
after the advisory was fixed would fail on the upload instead of reporting the
new audit.
