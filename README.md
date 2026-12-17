# Automated UC Metric Views

Automated UC Metric Views recommends and builds Unity Catalog metric views from your SQL workload.
It reads `system.query.history`, finds query shapes that repeat and cost real compute, and
generates a metric view for each shape. Consumers then read the metric view with `MEASURE()`: the app
gives each team the rewritten SQL and tracks the move, and materializations, when planned, keep the
aggregates fresh. Databricks SQL does not redirect queries on the base tables to a metric view.

It ships as one Databricks Asset Bundle: a Databricks App (React frontend, FastAPI backend, Lakebase
state), a discovery job, and an adoption job.

## How it works

```
 system.query.history
        |
        v
 1. Discovery job    parse SQL, extract structure, weight by workload cost, mine repeated shapes
        |
        v
 2. Candidates       groups of query shapes that share sources, joins and grain
        |
        v
 3. Generate         build the metric view YAML and DDL from mined dimensions and measures
        |
        v
 4. Validate         rewrite example queries to MEASURE() and compare results with the originals
        |
        v
 5. Finalize         create the governed metric view, grant access, mark covered patterns
        |
        v
 6. Adoption job     daily: measure how consumers read each view and flag unused or regressed views
```

The discovery job is deterministic. The language model only writes names and descriptions, and it
runs in the app, never in discovery. Discovery reads `system.query.history` once: it materializes the filtered rows with an in-scope flag (out-of-scope
rows keep only the flag), takes both counts from that snapshot, and keeps the scoped rows and the parsed results in a
DataFrame cache, with a Delta staging table as the fallback where the cache is unavailable.
After a successful run it keeps the staging partitions of the newest five runs and deletes the rest.

## Key features

- **Workload-weighted mining.** Queries are grouped by structure, not by text. Literal values and
  aliases are ignored. Groups are ranked by frequency times duration, with recency decay and a
  per-user diversity factor so one dashboard cannot dominate.
- **Discovery pipelines.** Several discovery scopes, each with its own copy of the settings and its own schedule,
  each on its own job. A pipeline ages only the candidates it found, and a new pipeline starts from the current
  Settings.
- **Aggregate coverage.** Measures include plain aggregates, `COUNT(DISTINCT)`, expression measures
  and composed ratios such as `SUM(x) / COUNT(*)`. Dimensions include plain columns and deterministic
  expressions such as `date_trunc('MONTH', o_orderdate)` or a `CASE` bucket.
- **Join safety.** Every join hop must be many-to-one, or one-to-many with the repeated table as the fact
  source, before any DDL is produced. The check uses primary and unique constraints, or an exact duplicate-key
  probe on the warehouse. A one-to-many join needs DBR 18.1 or later; on older warehouses those measures are
  left out and reported. A measure on a joined lookup is kept only for `MIN`, `MAX` and `COUNT(DISTINCT)`.
  An INNER join in the mined SQL that drops source rows gets a warning, because the view keeps them.
- **Result equivalence.** Validation reruns each example query on the metric view, pins the
  original to the Delta versions it reads, and compares results. Mismatches are reported, not hidden. An
  example that reads a table or join the view does not have is not compared, and an original that double
  counts a table's rows is reported with the corrected query instead of being compared.
- **Governed creation.** Every DDL statement runs as the app service principal. Before it runs, the
  caller's own token must be able to read every table the view reads (the stored sources, the tables
  in the mined SQL, and any source or join in an edited definition) and use the warehouse. The DDL
  is limited to the registered view in the output schema. Owners may change agent metadata and remove
  unreferenced fields; structural edits, schedule overrides and finalized-view DDL changes need an admin.
  Expressions may call only Databricks built-in functions (no UDFs), and generation never emits one.
  The app creates metric views only. Non-admins see reader counts, not reader identities, and see a view's
  DDL and field map only as its owner.
- **Consumer access.** `consumer_principals` (admin only, Settings) lists the groups or users granted `SELECT`
  on each created view. A consumer reads the view with the owner's rights (the app service principal), not
  their own, so a grant also exposes every source row the view reveals. Grant only principals allowed to see
  all of them. Settings warns when the list includes a broad group (`account users` or `users`); the save still
  goes through.
- **Materialization planning.** Grains and refresh schedules come from the query read pattern and
  the update cadence of each source table.
- **Adoption monitoring.** Reads, migration from legacy statements, latency and usage state
  (`NEW`, `ACTIVE`, `AT_RISK_UNUSED`, `UNUSED`, `REGRESSED`, `UNKNOWN`) are tracked per view. The adoption
  job also checks the five most frequent legacy statements against their rewrites with the same equivalence
  test as Validate, and shows each as verified, results differ, or not verified. Results are cached per view,
  so a check runs again only when the legacy text or the view changes.

## Quick start

Check the requirements and limitations in [docs/INSTALL.md](docs/INSTALL.md), section 1, then install from the
repository root with one command:

```bash
python3 scripts/install.py -t dev --profile <cli-profile> --warehouse-id <warehouse-id> \
  --catalog <catalog> --source-schema <source_catalog>.<source_schema>
```

For production, where the jobs run as a service principal, add `-t prod --create-job-sp aumv-job
--account-id <account-id> --pii-group` (docs/INSTALL.md, Quick install). The script deploys the bundle, starts
the app, applies the grants and sets the output location; it lists what still needs an account admin.

## Documentation

- [docs/INSTALL.md](docs/INSTALL.md): prerequisites, permissions, deployment, verification,
  configuration reference, upgrade, uninstall and troubleshooting
- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): components, mining algorithm, generation,
  validation, materialization, adoption, authorization model and known limitations

## Repository layout

```
databricks.yml        Bundle: targets and variables
resources/            Bundle resources: app, jobs, schemas, Lakebase
app/                  Databricks App: main.py, app.yaml, backend/, frontend/, notebooks/
app/src/              Mining and generation library shared by the app and the jobs
scripts/              One-command install, grants bundles cannot manage, pipeline job cleanup, Lakebase reset
tests/unit/           Unit tests
tests/integration/    Integration tests against a workspace (make integration)
Makefile, pyproject.toml  Developer tasks and tool configuration (see CONTRIBUTING.md)
docs/                 Installation and architecture
```

## License

This project is licensed under the Databricks License. See [LICENSE.md](LICENSE.md). Third-party
notices are in [NOTICE.md](NOTICE.md).

## Security

To report a security vulnerability, follow the instructions in [SECURITY.md](SECURITY.md).

## Disclaimer

This project is provided as-is for reference. It is not an official Databricks product. It carries no
SLA or formal support. Issues are handled on a best-effort basis through GitHub issues.
