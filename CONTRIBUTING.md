# Contributing

Thanks for helping improve Automated UC Metric Views. Issues and pull requests are welcome on GitHub.

## Report a problem or ask for a feature

Open a GitHub issue with:

- what you ran (app screen, job, or bundle command) and what you expected;
- the error text, with workspace URLs, tokens, table names and SQL literals removed;
- your Databricks Runtime or SQL warehouse version.

Report security vulnerabilities through [SECURITY.md](SECURITY.md), never in a public issue.

## Development setup

Prerequisites: Python 3.11 or later, Node.js 20 or later, and the Databricks CLI for deployment.

```bash
make dev        # .venv with Python 3.11 and requirements-dev.txt, then npm ci in app/frontend
```

`make help` lists every target.

## Run the checks

Every pull request runs the same checks in GitHub Actions (`.github/workflows/ci.yml`):

```bash
make fmt        # ruff format and ruff check --fix
make lint       # ruff format --check, ruff check, mypy
make test       # unit tests with an 83% coverage gate, then the wall-clock budget tests
make frontend   # eslint and the production build
```

Unit tests live in `tests/unit`. The unit suite fails on any skipped test, so a broken import cannot pass as a skip.

## Integration tests

`tests/integration` runs against a Databricks workspace with the
[databricks-labs-pytester](https://github.com/databrickslabs/pytester) fixtures. Each test creates its own schema,
tables, notebook, job or Lakebase database and removes them at the end. It checks, on real services:

- the rewritten `MEASURE()` queries return the same results as the original SQL on a metric view (warehouse);
- the app's Lakebase schema, a second start, and the per-pipeline candidate lifecycle (Lakebase);
- the Jobs API accepts the settings of a discovery pipeline job (Jobs);
- a deployed app answers with a healthy database and lists its pipelines (app).

Set the environment, then run `make integration`:

| Variable | Needed by | Value |
|---|---|---|
| `DATABRICKS_HOST`, and the SDK authentication (a CLI profile with `DATABRICKS_CONFIG_PROFILE`, or `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`) | every test | The test workspace |
| `DATABRICKS_WAREHOUSE_ID` | warehouse tests | A SQL warehouse on DBR 17.3 or later |
| `AUMV_TEST_CATALOG` | warehouse tests | A catalog where the tests may create and drop schemas |
| `AUMV_TEST_LAKEBASE_ENDPOINT` | Lakebase tests | `projects/<project>/branches/<branch>/endpoints/<endpoint>`; the test identity creates and drops a database there |
| `AUMV_TEST_JOB_SP` | Jobs test | Application ID of a service principal the test identity holds the Service Principal User role on |
| `AUMV_TEST_APP_URL` | app tests | URL of a deployed app the test identity can use |

A test whose variables are missing is skipped. The `acceptance` workflow (`.github/workflows/acceptance.yml`) runs
the suite nightly and on demand, with these values from the repository secrets and variables. It runs only in a
repository that sets the `DATABRICKS_WAREHOUSE_ID` variable.

CI also runs a secret scan (gitleaks), dependency audits (`pip-audit`, `npm audit`) and CodeQL.

To try a change end to end, deploy the bundle to a development workspace as described in
[docs/INSTALL.md](docs/INSTALL.md).

## Pull requests

- Keep each pull request focused on one change and describe what it fixes and how you tested it.
- Add or update tests for every behavior change. Correctness changes to mining, generation,
  rewriting or validation need a test that fails without the fix.
- Keep generated SQL deterministic: the LLM only names and labels fields, it never writes DDL.
- Update docs/ARCHITECTURE.md or docs/INSTALL.md when you change behavior, permissions or configuration.
- A code owner (see `CODEOWNERS`) reviews and merges. CI must be green.

## License

By contributing, you agree that your contributions are licensed under the Databricks License in
[LICENSE.md](LICENSE.md).
