# Development and validation

This is the canonical check guide for contributors and repository agents. Commands
run from the repository root unless stated otherwise. Workflow files define the
current CI matrices; adjust this guide when those files change.

## Structure and contracts

| Area | Implementation | Checks and docs |
| --- | --- | --- |
| Submission and lifecycle | `client.py`, `utils/`, `k8s/` under `spark_on_k8s/` | `tests/test_spark_client.py`, `tests/utils/`, `tests/k8s/`, `tests/integration/spark/` |
| Documents and plans | `jobs.py`, `planning.py`, `cli/job.py` | `tests/test_jobs.py`, `tests/cli/`, [job files](user-guide/jobs.md) |
| CLI and SQL | `cli/`, `sql/` | `tests/cli/`, `tests/sql/`, [automation](user-guide/automation.md), [SQL](user-guide/sql.md) |
| API, policy and proxies | `api/`, `remote.py` | `tests/api/`, [remote submission](user-guide/remote-submission.md) |
| Airflow | `airflow/` | `tests/airflow/`, [Airflow](user-guide/airflow.md) |
| Shared console | `frontend/src/` | `frontend/tests/`; both Python static asset trees |
| Diagnostics and recorder | `diagnostics.py`, `doctor.py`, `history/` | `tests/test_diagnostics.py`, `tests/history/`, [diagnostics](user-guide/diagnostics.md), [history](user-guide/run-history.md) |
| Packaging and deployment | `pyproject.toml`, `uv.lock`, `docker/`, `chart/` | `tests/chart/`, built wheel checks, [releases](releases.md) |

Keep UI behavior in shared components; host entry points only supply transports and
context. Preserve machine-readable schemas and exit codes separately from human
messages. Treat active, absent, terminal and unknown outcomes as different states.
See [support boundaries](user-guide/support.md) before adding a public contract, and
classify a new surface in [interface stability](user-guide/stability.md).

[CODEOWNERS](https://github.com/hussein-awala/spark-on-k8s/blob/main/.github/CODEOWNERS)
maps these areas to their review owners; update it when an area is added or moved.
The [governance policy](https://github.com/hussein-awala/spark-on-k8s/blob/main/GOVERNANCE.md)
explains how contributors become reviewers and area maintainers.

## Choose checks by change

| Touched behavior | Minimum relevant route before PR |
| --- | --- |
| Documentation prose, links or agent instructions | Strict docs build; validate edited skills; no runtime matrix solely for prose |
| Core, CLI, SQL or offline planning | Focused regression tests, core/API profile and Ruff; installed wheel if packaging/import behavior changes |
| Submission, wait, retry, cancel or cleanup | Relevant unit profiles plus real Spark Kubernetes workflow; Airflow Kubernetes workflow for operator/trigger lifecycle changes |
| Airflow or provider packaging | Installed-wheel Airflow 3 and 2.11 profiles; native task UI backend checks on Airflow 3 |
| API/remote/proxy behavior | `tests/api/` and relevant CLI tests; browser checks when browser transports or URLs change |
| Frontend | Format, build, both packaged asset trees and browser tests; relevant API/Airflow backend tests |
| Helm | `tests/chart/` with Helm installed; regenerate chart documentation and strict docs build |
| Dependencies/build/release | Lock check, applicable installed-wheel profiles, package build and affected runtime workflows |
| Connect | `tests/test_connect.py` plus real Connect workflow for client/protocol changes |
| Jupyter example or helper | Exact notebook kernel/Kubernetes runner in the Connect workflow, helper failure-path checks, strict docs and download parity |
| Experimental dbt adapter | Separate locked profile, installed plugin/core wheels, lifecycle/cursor tests and all three Kubernetes transport jobs |
| Starter/example runtime | Its output assertions in the advertised runtime; extend the corresponding workflow when support claims change |

Do not run every expensive matrix locally for a small change. Do not omit a
relevant runtime requirement because its unit tests pass. Use CI for unavailable
Docker, Kubernetes or alternate interpreters and record the pending check. Once
checks pass, repeat them only after relevant changes or newly discovered risks.

### Pull requests that change only the console

When the only files matching the test filter are under `frontend/` or are the
six generated JS, CSS and license files listed in `ci.yml`, CI runs the full
Linux Core/API and Airflow matrices, combined coverage, browser tests, packaging
and documentation. It omits the three macOS Core/API rows. Any additional
test-triggering path restores them, including Python code in either UI host.

The Spark, Airflow and dbt Kubernetes workflows also exclude those six generated
files from pull request triggers. Their other triggers still apply independently.
Pushes to `main` retain the original path filters and full matrices, and manual
dispatch runs each selected workflow in full for release qualification.
When changing bundle names or routing, update `tests/test_ci_routing.py` and
the four workflows together.

## Python profiles

Use Python 3.11+ and `uv` 0.13.7, matching CI. Keep `uv.lock` committed. Profiles
below use separate environments so concurrent checks do not replace each other's
packages. The test group is otherwise selected by default.

Core/API (CI covers Python 3.11–3.15, plus selected macOS ARM64 combinations):

```bash
UV_PROJECT_ENVIRONMENT=.venv-core uv sync --python 3.12 --locked --no-default-groups --group test --extra api --extra sql
.venv-core/bin/python -m pytest tests --ignore=tests/airflow
```

Pass a test path or `-k` expression for the initial focused run. Install Helm for
chart tests. The CI profile requires collected tests and rejects skips; unavailable
tools are not a passing result.

For the remote submission ledger, run the installed API wheel against
a disposable PostgreSQL database. The test user must be able to create and drop
schemas. Set `REMOTE_TEST_DSN` to that database before running these commands.
CI runs this profile separately and requires its coverage alongside Core/API
and both Airflow profiles.

```bash
(
  set -e
  export UV_PROJECT_ENVIRONMENT=.venv-remote
  uv sync --locked --python 3.12 --no-default-groups --group test --extra api --no-install-project
  wheels="$(mktemp -d)"
  uv build --wheel --out-dir "$wheels"
  uv pip install --python .venv-remote/bin/python --no-deps "$wheels"/*.whl
  uv pip install --python .venv-remote/bin/python 'psycopg[binary]==3.3.11'
  uv pip check --python .venv-remote/bin/python
  .venv-remote/bin/python -I tests/run_installed_tests.py tests/api/postgres_submission.py
)
```

A virtual environment isolates Python packages, but not Airflow's default home,
configuration or metadata database. Each profile below uses its own fresh scratch
`AIRFLOW_HOME` and `AIRFLOW_CONFIG` inside a subshell, before importing Airflow.
This avoids Airflow 2 reading settings written by Airflow 3 (such as its XCom
backend) and leaves the user's existing Airflow configuration untouched. Keep
these settings on focused reruns too; do not copy one version's configuration into
the other profile. Scratch homes remain available for inspecting failed runs.

Airflow 3 (CI selects 3.4.1 on Python 3.11–3.14; use only `airflow-ui` so the
standalone API extra cannot hide a missing native-UI dependency):

```bash
(
  export AIRFLOW_HOME="$(mktemp -d "${TMPDIR:-/tmp}/spark-airflow3.XXXXXX")"
  export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"
  UV_PROJECT_ENVIRONMENT=.venv-airflow3 uv sync --python 3.12 --locked --no-default-groups --group test --extra airflow-ui
  uv build --wheel
  uv pip install --python .venv-airflow3/bin/python --no-deps --reinstall dist/*.whl
  .venv-airflow3/bin/python -I tests/run_installed_tests.py tests/airflow
  uv pip check --python .venv-airflow3/bin/python
)
```

CI also resolves both extras against Airflow 3.4.0's original constraints and
the [3.4.1 installation constraints](user-guide/airflow-upgrade.md#airflow-341-installation).
Keep these checks separate from the installed-wheel tests, which use `uv.lock`.

Airflow 2.11.2 uses a **fresh separate environment** on Python 3.11 or 3.12 (the
CI legacy row uses 3.12). Never downgrade an Airflow 3 environment: its separate
core/task-SDK packages can remain installed.

```bash
(
  export AIRFLOW_HOME="$(mktemp -d "${TMPDIR:-/tmp}/spark-airflow211.XXXXXX")"
  export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"
  UV_PROJECT_ENVIRONMENT=.venv-airflow211 uv sync --python 3.12 --locked --no-default-groups --group test
  uv pip install --python .venv-airflow211/bin/python '.[airflow]' 'apache-airflow==2.11.2'
  .venv-airflow211/bin/python -c 'import airflow; assert airflow.__version__ == "2.11.2"'
  uv build --wheel
  uv pip install --python .venv-airflow211/bin/python --no-deps --reinstall dist/*.whl
  .venv-airflow211/bin/python -I tests/run_installed_tests.py tests/airflow --ignore=tests/airflow/ui
  uv pip check --python .venv-airflow211/bin/python
)
```

Use the environment's Python directly after installing the wheel or legacy
override: `uv run`/`uv sync` can restore the editable project or locked Airflow 3.
Exclude only the native UI suite from Airflow 2; remaining profile tests must run
without skips. CI also verifies interpreter versions, provider discovery, lazy
plugin registration, packaged assets and absence of unintended API imports.

For core packaging changes, build and install the wheel into `.venv-core` with
`uv pip install --python .venv-core/bin/python --no-deps --reinstall dist/*.whl`,
then run `.venv-core/bin/python -I tests/run_installed_tests.py tests --ignore=tests/airflow`.
The runner rejects editable installations and imports outside the environment.
Use a fresh build output directory or remove only known stale build outputs before
using `dist/*.whl`; it must identify exactly the wheel under review.

## Formatting, packaging and documentation

```bash
UV_PROJECT_ENVIRONMENT=.venv-quality uv sync --python 3.12 --locked --no-default-groups --group lint --group docs --all-extras
.venv-quality/bin/ruff check .
.venv-quality/bin/ruff format --check .
.venv-quality/bin/sqlfluff lint examples/airflow
uv lock --check
uv build
.venv-quality/bin/helm-mkdocs chart -o docs/helm-chart
.venv-quality/bin/mkdocs build --strict
.venv-quality/bin/python scripts/check_docs.py site
```

For prose-only edits, the last three commands are sufficient once the documentation
environment exists. The full site generates Python API reference pages, so its
build environment needs the documented extras even when the prose itself does not
exercise them. Generated chart docs and `site/` are ignored outputs; do not commit
them. The offline link check also validates generated HTML anchors and local assets;
external sites and version-switcher destinations need a published-site review.
Keep instructions canonical and link them from the README rather than
maintaining additional command copies.

A user-visible change also adds its PR link to the planned file in `release-notes/`
when one exists, under the matching section. Published release bodies are
historical records; see [release notes](releases.md#release-notes) before editing
one. `python scripts/release_notes.py check` validates the files without building
the site.

Repository skills are small Markdown packages. If the installed skill-creator
validator is available, run its `scripts/quick_validate.py` against each edited
folder in `.agents/skills/`. Also read every relative reference and dry-run a
representative task without publication: syntactic validation does not establish
that a release skill respects authorization or selects the correct tests.

## Shared frontend

Use Node.js 26 and the committed npm lockfile. From `frontend/`:

```bash
npm ci
npm run format:check
npm run build
npx playwright install chromium
npm test
```

`npm run build` checks TypeScript and regenerates both
`spark_on_k8s/api/webserver/static/ui` and `spark_on_k8s/airflow/ui/static`.
Commit both asset sets and license notices with source changes. CI rebuilds and
rejects stale or untracked assets. Fixtures use mocked services and are not
packaged in the wheel. A passing fixture test is not a browser-to-cluster test.
`npm run dev` serves fixtures; `npm run test:ui` opens the interactive test runner.
For the packaged app, start the API as documented and open `/webserver/apps`,
respecting its configured URL prefix.

## Real runtime checks

Use only a disposable, explicitly selected kind cluster. The workflow setup pins
images/tooling, installs a built wheel, creates its own test resources, applies
bounded deadlines and uploads diagnostics before cleanup. Never point these tests
at an arbitrary current kubeconfig context.

- `.github/workflows/spark-compatibility.yml` runs
  `tests/integration/spark/run_kubernetes.py`. Use its image-building and kind setup
  steps, then pass `--kubeconfig`, `--context`, `--image`, `--spark-version` and
  `--artifacts` as specified by the runner. It covers real Python, SQL, failure and
  Java submissions (the Java run uses a hashed long driver name), executor ownership,
  resource cleanup and rollback after an admission-rejected driver. A `max_runtime`
  run must end `Failed`/`DeadlineExceeded` with released executors and a
  `deadline_exceeded` diagnosis, then the installed `apps prune` CLI previews and
  deletes it until its owned objects are garbage-collected. Changes to lifecycle
  behavior extend this harness instead of adding a second client harness.
- `.github/workflows/airflow-kubernetes.yml` runs
  `tests/integration/airflow/run_kubernetes.py` against Airflow 2.11.2 and 3.4.1
  on Python 3.12 with one representative Spark 4.0.5 image. Six cases cover success,
  executor-backed application failure and Pending/Unschedulable startup timeout,
  each synchronously and with real deferred-task resumption. Two mapped cases
  exercise deferred tasks and reattachment after Airflow clears XCom. A ninth
  case kills the submission process before the driver XCom write. The retry
  must adopt the original driver by task-key label and finish with the same UID.
  The runner uses `DAG.test()` in a Kubernetes pod with a real database, XCom and
  inline triggers. A deployed scheduler detecting worker loss and a separate
  triggerer process remain outside this coverage.
- `.github/workflows/spark-connect.yml` runs `tests/integration/connect/run.py`
  against a separate local Spark Connect server for client compatibility. Its
  Kubernetes job additionally creates Spark 4.0.5/4.3.0 servers with real executors
  and exercises SDK/CLI receipts, query readiness and version reporting, label-based
  server listing, session independence, failure handling and ownership-safe deletion
  using `tests/integration/connect/run_kubernetes.py`.
  The same image matrix runs `tests/integration/jupyter/run_kubernetes.py`, executing
  the canonical `examples/jupyter/spark_connect.ipynb` with a real IPython kernel.
  It performs a planned kernel restart, reconnects to the same driver, verifies
  distributed results and notebook table output, then observes owned cleanup.
  This covers kernel execution, not manual JupyterLab browser interaction or an
  abrupt kernel/driver crash. Use the locked `notebook` group plus `connect` extra
  in its isolated Python 3.12 environment; the workflow installs the built wheel.
  Each Kubernetes row intentionally overrides the locked thin client with
  `uv pip install --python .venv/bin/python --no-deps "pyspark-client==$SPARK_VERSION"`,
  then runs `uv pip check`, pairing clients and servers at 4.0.5 and 4.3.0.
  Run the environment's Python directly after that override: a subsequent sync
  can restore the locked client or editable package. Preserve the notebook's
  local-row DataFrame case; passing range queries alone does not establish that
  newer client APIs work against an older server.
  The notebook writes `notebook-result.json`; the runner publishes aggregate
  `result.json` after fixture and tunnel cleanup, so passing cells alone do not
  establish a passing integration run. Keep the executed notebook and cleanup
  evidence with the result. The [Jupyter guide](user-guide/jupyter.md) documents
  interactive use. With `--notebook private_connect_quickstart.ipynb`, the same
  runner executes the private server quickstart against a placeholder pull Secret
  and a random credential Secret it creates. It checks Secret references, node
  selection and cleanup from `quickstart-result.json`, and fails if the credential
  value appears in any saved evidence. The pull Secret is referenced but unused,
  because kind nodes already hold the image; registry authentication is not covered.
- `tests/integration/starters/check.py` verifies ETL, Iceberg and retrieval
  output and replay in the selected Spark image. The related `check_ai.py`
  exercises paragraph refresh, batch inference and evaluation on Spark 4.3.0.
  Container-local checks do not validate shared storage on a target cluster.
- `tests/integration/sso_gateway/check.sh` is an opt-in check that no workflow runs.
  It deploys `examples/sso-gateway` with a mock OIDC provider in a kind cluster named
  `sso-gateway-ci`; see the [single sign-on gateway guide](user-guide/sso-gateway.md#validation)
  for its scope. Run it when changing that example, the console's routes, origin
  checks or Spark UI proxy headers, and record the result in the PR.
- `.github/workflows/chart-kubernetes.yml` builds a `chart-ci` API image from the
  checkout and runs two jobs, each on its own kind cluster. `tests/integration/chart/check.sh`
  installs and upgrades the source chart. `tests/integration/chart/upgrade.sh`
  rehearses upgrades from the newest published chart, pinned by digest with the
  API image of its `appVersion`. Both releases use
  `tests/integration/chart/published-values.yaml`. The first grants write access
  in `analytics` and keeps legacy RBAC names. The second explicitly requests
  read-only access across namespaces with namespace-qualified RBAC names.
  An invalid listener port must fail before changing the release. The rehearsal
  then upgrades the first release by passing its values again and the second
  with `--reset-then-reuse-values`, clearing the old image digest. Before and
  after the upgrades and after rollback it verifies the image, readiness,
  `helm test`, non-root pod user, custom label, permissions and RBAC object UIDs.
  The published chart, API image and `busybox` test image require network access.

Run the upgrade rehearsal locally on a disposable kind cluster. The separate
kubeconfig keeps kind's context out of your default configuration; the script
refuses any context other than `kind-chart-upgrade-ci`. Set `KIND_NODE_IMAGE` to
the workflow's pinned `kindest/node` reference:

```bash
uv export --locked --no-default-groups --extra api --no-emit-project --output-file tests/integration/chart/requirements.txt
uv build --wheel --out-dir tests/integration/chart/dist
docker build -t ghcr.io/hussein-awala/spark-on-k8s:chart-ci tests/integration/chart
export KUBECONFIG="$(mktemp -d)/kubeconfig"
kind create cluster --name chart-upgrade-ci --image "$KIND_NODE_IMAGE" --wait 120s
kind load docker-image --name chart-upgrade-ci ghcr.io/hussein-awala/spark-on-k8s:chart-ci
bash tests/integration/chart/upgrade.sh
kind delete cluster --name chart-upgrade-ci
rm tests/integration/chart/requirements.txt
```

The image installs every wheel in `tests/integration/chart/dist`, so remove stale
wheels before building. The generated `requirements.txt` is not ignored; do not
commit it.

After the Airflow workflow's wheel/image build and disposable-cluster setup, its
host command is:

```bash
.venv/bin/python -I tests/integration/airflow/run_kubernetes.py \
  --kubeconfig "$RUNNER_TEMP/airflow-kubeconfig" --context kind-airflow-compat \
  --airflow-image "airflow-compat:$AIRFLOW_VERSION" --airflow-version "$AIRFLOW_VERSION" \
  --spark-image airflow-spark:4.0.5 --spark-version 4.0.5 \
  --artifacts "$RUNNER_TEMP/airflow-kubernetes-results"
```

A valid result includes `result.json` with all nine cases passed, the Airflow log,
Kubernetes pod/event/log evidence and kind logs. See the
[harness boundary](https://github.com/hussein-awala/spark-on-k8s/blob/main/tests/integration/airflow/README.md)
before claiming broader scheduler coverage.

Release helpers have focused offline tests in `tests/release/`:
`python -m pytest tests/release`. Packaging-related PRs also build a nonpublishing
preview in `.github/workflows/release.yml`; actual release eligibility is a separate
exact-commit gate. See the [dry-run procedure](releases.md#implementation-and-dry-run).

The [Spark compatibility guide](user-guide/spark_compatibility.md) describes the
selected version matrix and local Spark fallback. Local mode is useful additional
evidence but does not validate Kubernetes RBAC, pod networking or garbage collection.
Record workflow URL, tested commit, scenario results and any omitted environment
in PR/release validation. A failed or unexecuted scenario is not coverage.


## Experimental agent tools

The [agent guide](user-guide/agents.md) covers user-facing skills under
`skills/` and the separate stdio adapter in `integrations/mcp/`. The
**Experimental agent tools** workflow checks Python 3.11 and 3.14 without
a model or cluster. The tests launch actual MCP clients, call the installed
CLI, and simulate Kubernetes responses. Run them first against the locked
0.14 release and then against a wheel from this checkout.

```bash
UV_PROJECT_ENVIRONMENT="$PWD/.venv-mcp" uv sync \
  --project integrations/mcp --locked --python 3.12 --group test --no-editable
.venv-mcp/bin/python -I tests/run_installed_tests.py -q integrations/mcp/tests
uv build --wheel --out-dir dist/agent-check
uv pip install --python .venv-mcp/bin/python --no-deps --reinstall dist/agent-check/*.whl
uv pip check --python .venv-mcp/bin/python
.venv-mcp/bin/python -I tests/run_installed_tests.py -q integrations/mcp/tests
```

The incident CLI replay test requires `inspect_run` and skips older SDKs. Review
fixture changes against the independent inputs in `test_cases.py` and the
answer key in `integrations/mcp/examples/ANSWERS.md`.

## Experimental dbt integration

`integrations/dbt/` is a separate Python distribution with its own lockfile. Its
`dbt.adapters.spark_on_k8s` namespace reuses upstream Spark macros; the
`spark_on_k8s_dbt` package owns the full command lifecycle. Changes to either must
keep server ownership independent from dbt's intermediate connection cleanup.

```bash
UV_PROJECT_ENVIRONMENT="$PWD/.venv-dbt" uv sync \
  --project integrations/dbt --locked --python 3.12 --group test
uv build --project integrations/dbt --wheel --out-dir dist/dbt-check
uv pip install --python .venv-dbt/bin/python --no-deps --reinstall dist/dbt-check/*.whl
.venv-dbt/bin/python -I -m pytest -p no:cacheprovider integrations/dbt/tests
uv pip check --python .venv-dbt/bin/python
```

Use `tests/integration/dbt/run_kubernetes.py` as documented in that directory's
README for real runtime checks. The adapter requires a released SDK, so the locked
sync installs `spark-on-k8s` from PyPI; changes to the SDK in this checkout reach the
adapter only after an SDK release raises that requirement. The **Experimental managed
dbt** workflow installs the adapter wheel with that locked SDK and tests Thrift, Connect and ADBC separately on Spark 4.3.0/Python 3.12,
with fixtures and cleanup evidence. For the ADBC job, [install the native driver](user-guide/dbt.md#adbc-over-spark-connect)
in the active test environment and pass `--method adbc`. A mock test or receipt alone does not prove
SQL execution, table persistence or resource disappearance. Keep the published
[profile and command guide](user-guide/dbt.md) synchronized with this runner.

## Dependency updates and vulnerability scanning

`.github/dependabot.yml` opens weekly version-update pull requests, proposing a
release only after it is seven days old:

| Ecosystem | Files | Policy |
| --- | --- | --- |
| GitHub Actions | `.github/workflows/` | Keeps full-SHA pins and their version comments; groups minor/patch updates |
| uv | `uv.lock`, `integrations/dbt/uv.lock`, `integrations/mcp/uv.lock` | Lockfile-only: refreshes locked and transitive versions within the declared ranges and pins; groups minor/patch updates. Excludes the Airflow core distributions and `pyspark-client`, whose versions workflows pin and assert |
| npm | `frontend/` | Groups the React packages, and minor/patch development tooling updates |
| Docker | `docker/Dockerfile`, `tests/integration/chart/Dockerfile` | Updates the shared Python base tag and digest in both files together |

Review these pull requests through the dependencies route in
[Choose checks by change](#choose-checks-by-change). A React or Vite update can
change the packaged console assets: run `npm ci` and `npm run build` in `frontend/`
and commit both asset trees to the pull request, as CI rejects stale assets. A base
image update changes the published API image; the release workflow's nonpublishing
container check runs on it.

Dependabot's workflow runs do not receive the repository's Actions secrets. The
**Combined coverage** job still requires and reports every coverage profile on these
pull requests, but it does not fail when Codecov refuses the upload. Add
`CODECOV_TOKEN` as a Dependabot secret to upload their coverage as well.

Dependabot cannot update the following, so change them deliberately with their
dependents: the uv version in workflow setup steps, `uv_build` and this guide; Helm,
Node.js, Java, kind and `coverage` versions in workflows and scripts; Python,
Airflow and Spark versions, image digests and `pyspark` pins in workflow matrices
and environments; Dockerfiles whose base comes from a build `ARG`, the Airflow
harness, dbt Hadoop and lakehouse starter images; declared ranges and exact pins
in each `pyproject.toml` (with `.pre-commit-config.yaml` for Ruff and SQLFluff).

The **Vulnerability scan** workflow (`.github/workflows/security-scan.yml`) runs
daily, on demand, and for pushes to `main` and pull requests that change a lockfile,
project manifest, `docker/` or the image preparation script:

- OSV-Scanner checks `uv.lock`, `integrations/dbt/uv.lock`, `integrations/mcp/uv.lock` and
  `frontend/package-lock.json`. The uv lockfiles contain every extra and dependency
  group, so a finding may affect only test, documentation or tooling profiles.
- Grype scans the API image built from `docker/` with the release workflow's frozen
  inputs (amd64, placeholder version, never published). It reports only
  vulnerabilities with an available fix.

The workflow is report-only: findings never fail it or block a merge. A job fails
only when it cannot complete its scan, for example when the image does not build or
the scanner writes no results, because an unexecuted scan is not a clean result. Findings appear under **Security > Code scanning**, with a count in the
job summary, and the SARIF files are kept as `osv-scanner` and `grype-api-image`
workflow artifacts. Pull requests from forks only get the artifacts. On other pull
requests, GitHub's code scanning check annotates alerts that the change introduces;
it blocks a merge only if branch protection requires it. The repository's Dependabot
alerts setting separately reports advisories against the default branch's manifests.

To triage a finding:

1. Identify the exposure. `uv tree --frozen --invert --package NAME --all-groups`
   (add `--project integrations/dbt` or `--project integrations/mcp`) shows which extra or group
   pulls in a Python package; use `npm ls NAME` in `frontend/`. Image findings name
   the package and its location in the image.
2. If a fixed version fits the declared ranges, refresh the lock
   (`uv lock --upgrade-package NAME`, or `npm update NAME` for a transitive npm
   package) or merge the Dependabot update. Changing a declared range, an exact pin
   or the image's Python version is a compatibility decision; see the
   [support boundaries](user-guide/support.md).
3. Otherwise dismiss the code scanning alert with a reason, such as a profile that
   is not shipped. A dismissal persists across later scans.
