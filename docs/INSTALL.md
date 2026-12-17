# Install and operate

This guide installs Automated UC Metric Views with the Databricks Asset Bundle at the repository root. The bundle
creates the app, both jobs, the output and staging schemas, the Lakebase project and database, and, in prod, the
job identity's Lakebase role. `scripts/install.py` runs the whole install in one command. Sections 3 to 6 describe
the same steps for a manual or CI install.

## Quick install

Check the requirements in section 1. Then, from the repository root, with the CLI authenticated
(`databricks auth login`):

Development target, where the jobs run as you:

```bash
python3 scripts/install.py -t dev --profile <cli-profile> --warehouse-id <warehouse-id> \
  --catalog <catalog> --source-schema <source_catalog>.<source_schema>
```

Production target, where the jobs run as a service principal:

```bash
python3 scripts/install.py -t prod --profile <cli-profile> --warehouse-id <warehouse-id> \
  --catalog <catalog> --source-schema <source_catalog>.<source_schema> \
  --create-job-sp aumv-job --account-id <account-id> --pii-group
```

The script:

1. prod: creates the job service principal (`--create-job-sp <name>`), or uses an existing one
   (`--job-sp <application-id>`), gives it the Workspace access entitlement, and gives you the Service Principal
   User role on it, which the deploy needs;
2. checks the inputs and validates the bundle;
3. builds the frontend;
4. deploys the bundle. In dev, the database owner is your Lakebase role, which a new project creates: the
   script then deploys a second time with it;
5. starts the app;
6. prod: gives the job service principal read access to the bundle files;
7. applies the grants of section 5: system tables, the output catalog and each `--source-schema`, and, with
   `--account-id` and `--pii-group`, the app's Service Principal User role and the `databricks_pii_access` membership;
8. sets the output and staging locations, and the discovery scope of the first `--source-schema`, in the app.

It ends with the app URL and the list of steps it could not complete. Every step is safe to repeat: rerun the
same command to upgrade. `--dry-run` prints the plan and changes nothing. Pass other bundle variables
(section 3) with `--var key=value`, for example `--var app_name=<name>` or `--var app_user_group=<group>`.

Two grants need an account admin when the deployer is not one: the `databricks_pii_access` membership (a
manager of that group can also add it), and the system-table grants, unless `account users` already holds
them. The script reports what failed, and an admin applies it once (section 5).

`--account-id` (shown in the account console) lets the script give you the Service Principal User role on the
job service principal, which the deploy needs, and lets the app create discovery pipelines besides the Default
one. `--create-job-sp` requires it.

## 1. Requirements and limitations

### Requirements

Workspace:

- A Unity Catalog metastore and a workspace attached to it.
- Serverless compute enabled. The discovery and adoption jobs run on serverless notebook tasks.
- A SQL warehouse on Databricks Runtime 17.3 or later, or serverless SQL. Metric views need DBR 16.4
  or later. Materialization and agent metadata (display names, synonyms) need 17.3 or later with YAML
  specification 1.1. The app and its validation queries run on this warehouse.
- Lakebase Autoscaling enabled, for app state.
- System tables enabled and readable: `system.query` (query history), `system.access` (table
  lineage) and `system.billing` (usage and list prices).
- Model access: the Unity Gateway model service `system.ai.claude-opus-5-5`. If your region does not
  offer it, use a Model Serving endpoint that is available instead (see troubleshooting).

Identities:

- A deployer who can create apps, jobs, schemas and Lakebase projects, and, for prod, service principals.
- An account admin for two one-time grants (see Quick install).
- In prod, a service principal for the jobs. The script creates it, or you pass an existing one. The app gets
  its own service principal from the platform.

Tooling:

- Databricks CLI v1.18 or later, authenticated to the workspace (`databricks auth login`).
- Node.js 20 or later and npm, to build the frontend.
- Python 3.10 or later with `databricks-sdk`, to run the scripts in `scripts/`.
- Python and Node are needed only to build and to run the script. The app runs on the platform.

### Limitations

- **Query text.** Discovery parses `system.query.history.statement_text`, which is masked unless the reader is
  an account admin or a member of the account group `databricks_pii_access`. The job identity must be in that
  group, and membership lets it read the text of every query in the account.
- **Workload.** Discovery reads finished `SELECT` statements run on SQL warehouses, in the analysis window
  (default: the last 7 days), that ran at least 10 seconds and repeat at least 3 times (Settings change these
  floors). It skips statements with `UNION` or `UNION ALL` and statements on metric views. Query history can
  lag minutes to hours behind the queries.
- **Scope.** A discovery pipeline mines one catalog and schema, or the whole workspace, with optional
  exclusions. Mining several schemas on their own schedules takes one pipeline each.
- **Output.** A deployment writes to one output schema and one staging schema, shared by all its pipelines.
  The app creates metric views only, and only in the output schema.
- **Pipelines.** Pipelines besides the Default one need the prod target, whose jobs run as a service
  principal, and the Service Principal User role on it (`--account-id`). The role lets the app run any task as
  the job identity, so give `CAN_MANAGE` on the app only to people trusted with that identity. A dev install
  has the Default pipeline only.
- **Rewrites.** Some query shapes have no metric view rewrite and are reported as not covered: `QUALIFY`,
  `DISTINCT`, window functions, `ROLLUP`, `CUBE` and `GROUPING SETS`, self-joins and a few others
  ([ARCHITECTURE.md](ARCHITECTURE.md), section 9).
- **Runtime.** One-to-many joins need DBR 18.1 or later on the warehouse; on older runtimes their measures are
  left out of the view. Materialization needs DBR 17.3 or later.
- **Model.** The model writes display names, synonyms and descriptions, never the structure of a view.
  Without the Unity Gateway model, the app uses the serving endpoint of `llm_serving_endpoint`.
- **Cost.** Discovery, adoption and materialization refreshes run on serverless compute in your workspace and
  are billed to it. The Spend & Value page shows their cost. Every job of the deployment and its Lakebase project
  carry the tag `aumv_app` (`<app_name>/<lakebase_database_name>`), so `system.billing.usage` groups their spend
  by `custom_tags['aumv_app']`; the app's own compute is billed under its app id.

## 2. Identities and permissions

| Identity | Used for | Access it needs |
|---|---|---|
| App service principal (created by the platform) | Lakebase state, jobs `run_now`, `get_run`, `reset`, `update`, and `create` and `delete` for the discovery pipeline jobs, LLM calls, metadata reads, all DDL (CREATE, REFRESH, TAG, GRANT, DROP) in the output schema, consumer grants, cost and billing reads | `CAN_USE` on the warehouse (bundle), `CAN_MANAGE` on both jobs (bundle), `CAN_QUERY` on the serving endpoint (bundle), Service Principal User on the job run-as service principal for discovery pipeline jobs (script, `--account-id`), `CAN_CONNECT_AND_CREATE` on the Lakebase database (bundle), `USE SCHEMA`, `CREATE TABLE` and `CREATE MATERIALIZED VIEW` on the output schema (bundle; materialization pipelines run as the view owner), `USE CATALOG` on the output catalog and the system-table grants (script), `CAN_QUERY` on the model service, `BROWSE` on the source catalogs for metadata reads, and `SELECT` on the source schemas it generates from (script, see below) |
| Caller (a user, through the forwarded token) | Source access checks before generate, create and DDL edit, validation queries, and every action on the app | `SELECT` on every table the view reads (the stored sources, the tables in the mined SQL, and any source or join in an edited YAML), `CAN_USE` on the warehouse. Unity Catalog privileges, row filters and column masks apply to their queries. |
| Job run-as identity (service principal recommended, or the deployer in development) | Discovery and adoption jobs: reads `system.query.history` with statement text, `system.access.table_lineage`, `system.billing.usage`, `system.billing.list_prices`; writes staging Delta tables and Lakebase; re-validates, checks the top legacy rewrites (the same reads, through the same guards) and runs `EXPLAIN` and `DESCRIBE` on the metric views and their sources | System-table grants (script), membership of the account group `databricks_pii_access` for readable statement text (account admin or a manager of the group; script, `--pii-group`), the Workspace access entitlement, `USE SCHEMA` and `SELECT` on the output schema (bundle, prod target; covers DESCRIBE and EXPLAIN on the views), `CREATE TABLE`, `SELECT`, `MODIFY` on the staging schema (bundle, prod target), `USE CATALOG`, `USE SCHEMA` and `SELECT` on each source schema and `BROWSE` on each source catalog (script, `--source-schema`; BROWSE reads the `information_schema` metadata), a Lakebase role (bundle, prod target) with access to the app's tables (granted by the app on start) |

Why statement text needs `databricks_pii_access`: `system.query.history.statement_text` is returned
as `<REDACTED>` unless the reader is an account admin or a member of the account-level group
`databricks_pii_access`. Discovery needs the text to parse queries. The discovery job stops with a
`RuntimeError` only when the query-history window has zero readable statements and at least one masked
statement (`<REDACTED>`). If some statements in the window are readable, the job mines those and does not stop;
the masked ones are skipped. The adoption job counts masked statements as unknown and does not stop.

App admins are workspace admins and identities with `CAN_MANAGE` on the app. They change settings
and schedules, start discovery, refresh costs, force a cost or impact rebuild and force finalization.
Owners (the user who generated a view) and admins create, validate, finalize and roll back it. Edits follow
the rules in "Who can edit what" below. Everyone else sees mined and generated
SQL with literal values masked, sees other users only as an `is_owner` flag rather than their identity,
and sees no workspace host, warehouse id or statement text in diagnostics. The group metric view YAML is
shown to admins only, and the DDL, approved structure and field map of a view are shown to its owner and to
admins. Settings are readable by everyone except infrastructure keys (cluster and warehouse ids, node types,
consumer principals), which are admin only. Adoption shows reader counts only: reader identities are not stored. Consumption profiles (the read pattern of a candidate or group) show read counts and histograms to everyone; consumer hashes and the job, dashboard and notebook ids of periodic sources are admin only.
The app creates metric views only. A `MATERIALIZED_VIEW` generation type is refused.

**Who can edit what.** An owner may change agent metadata only: `display_name`, `comment`, `synonyms` and
`format` on existing fields and measures, and the top-level `comment`. An owner may also remove fields and
measures that nothing else references. Any other change needs an app admin: source, joins, filter, expressions,
window blocks, materialization, and adding a field or measure. An owner who attempts one gets 403
"structural changes need an admin; regenerate the view instead". Schedule overrides and any DDL change to a
finalized view need an admin. Every edit, by anyone, passes the same strict checks: top-level keys are limited
to `version`, `comment`, `source`, `filter`, `joins`, `dimensions`, `fields`, `measures` and `materialization`
(`parameters` is refused); duplicate YAML keys are refused; expressions are scalar SQL that may call only
Databricks built-in functions (no UDFs and no qualified function names); and the materialization block must
pass the planner rules (a valid schedule, refreshes per day within the configured cap, simple view names, and
references to fields that exist). Generation skips any mined aggregate that calls a UDF or a function outside the
built-in allowlist (reason `UDF_OR_UNSUPPORTED_FUNCTION_NOT_ALLOWED`), so generated views never call one.

## 3. Configure the bundle

Review the variables at the top of `databricks.yml`:

| Variable | Default | Meaning |
|---|---|---|
| `app_name` | `automated-uc-metric-views` | Databricks App name |
| `app_user_group` | `users` | Group whose members can open the app (`CAN_USE`, set by the bundle). The default lets every workspace user in |
| `catalog` | `main` | Catalog for the output and staging schemas. Set it to a catalog that exists in your workspace (`main` does not on every workspace) |
| `output_schema` | `metric_views` | Schema that receives generated metric views |
| `staging_schema` | `automated_uc_metric_views_staging` | Discovery intermediate tables |
| `warehouse_id` | (none) | Required, no default. SQL warehouse ID. `scripts/check_deploy_inputs.py` refuses an empty value |
| `lakebase_project_id` | `automated-uc-metric-views` | Lakebase project |
| `lakebase_branch_id` | `production` | Lakebase branch |
| `lakebase_database_id` | `automated-uc-metric-views` | Lakebase database resource ID |
| `lakebase_database_name` | `automated_uc_metric_views` | PostgreSQL database name |
| `lakebase_database_owner` | (empty) | Dev only. Lakebase role ID (a slug, not an email or an application ID) that owns the database: the deployer's owner role, which Lakebase creates with the project |
| `run_as_lakebase_role_id` | `aumv-job` | Prod only. Lakebase role ID (a slug) of the run-as service principal. The prod target creates the role and makes it the database owner |
| `llm_serving_endpoint` | `databricks-claude-opus-5-5` | Serving fallback for the LLM |
| `run_as_service_principal_id` | (none) | Application ID (a UUID) of the job identity. Required for prod, no default. The dev target sets it to empty, because dev runs the jobs as the deployer |

Check the inputs and the bundle:

```bash
python3 scripts/check_deploy_inputs.py -t dev --var warehouse_id=<warehouse-id>
databricks bundle validate -t dev -p <cli-profile> --var warehouse_id=<warehouse-id> --var catalog=<catalog>
```

`bundle validate` fails when a required variable has no value. It accepts an empty string, so the check script
also refuses an empty `warehouse_id`, and for prod an empty or non-UUID `run_as_service_principal_id`.

The development target (`dev`) prefixes the names it creates: jobs become `[dev <user>] <name>` and schemas
become `dev_<user>_<schema>` (for example `dev_alex_example_metric_views`). Use the deployed schema names in
Settings (step 6). `databricks bundle summary -t dev` lists them. The prod target uses the names as written.

The LLM model is set in [`app/app.yaml`](../app/app.yaml) (`LLM_GATEWAY_MODEL`), because the app reads
its runtime environment from that file.

The prod target creates the Lakebase role of the job identity: role ID `run_as_lakebase_role_id` (a slug), with
the application ID as its Postgres role. The role owns the database, and the app grants it access to the app's
tables on every start (step 5). The application ID never goes into a role ID. Dev runs the jobs as the deployer
and creates no role.

## 4. Deploy

`scripts/install.py` runs this step and the next two. The commands below are the same steps by hand.

Build the frontend. The built files are not committed; the bundle syncs them into the app:

```bash
(cd app/frontend && npm ci && npm run build)
```

The owner role is created with the Lakebase project, and the database needs its role ID. On a new project,
deploy once to create the project, list its roles, then deploy again with the role ID (the deployer's role is
the email with "@" and "." replaced by "-", for example `alex-example`):

```bash
databricks bundle deploy -t dev -p <cli-profile> --var warehouse_id=<warehouse-id> --var catalog=<catalog>
databricks postgres list-roles projects/<lakebase-project-id>/branches/production -p <cli-profile>
databricks bundle deploy -t dev -p <cli-profile> --var warehouse_id=<warehouse-id> --var catalog=<catalog> \
  --var lakebase_database_owner=<owner-role-id>
databricks bundle run automated_uc_metric_views -t dev -p <cli-profile>
```

The first deploy creates the project, the jobs and the schemas. The database step fails with `role not found`,
and the app is not created until the database exists. The second deploy, with the right owner role ID, creates
the database and the app. `bundle run` then starts the app from the synced source.

Development mode pauses the schedules, so resume the adoption schedule in the Jobs UI, or deploy the prod target.

Deploy the production target with a service principal for the jobs. One deploy creates the Lakebase project,
the job role, the database and the app. The service principal needs the Workspace access entitlement (workspace
settings, Identity and access): one created through the API has none, and its runs then fail with `does not have
access to Databricks Workspace`. The deployer needs the Service Principal User role on it to set the jobs' run-as
identity (`scripts/install.py` grants it with `--account-id`); the manager role alone is not enough.

```bash
python3 scripts/check_deploy_inputs.py -t prod \
  --var warehouse_id=<warehouse-id> \
  --var run_as_service_principal_id=<job-sp-application-id>
databricks bundle deploy -t prod -p <cli-profile> \
  --var warehouse_id=<warehouse-id> \
  --var run_as_service_principal_id=<job-sp-application-id> \
  --var run_as_lakebase_role_id=<job-role-id>
databricks bundle run automated_uc_metric_views -t prod -p <cli-profile>
```

`<job-role-id>` defaults to `aumv-job`, so it can be left out when the role has that name.

The prod target sets `run_as` on both jobs, adds the job identity to the staging schema grants, and adds it
to the output schema grants (`USE SCHEMA` and `SELECT`, which cover DESCRIBE and EXPLAIN on the views).
Apps do not accept a run-as identity that differs from their owner, so the app keeps its own identity.

**Deploy prod as the run-as service principal (CI).** The bundle root is `/Workspace/Users/<deployer>/.bundle/...`.
A workspace user's home folder is private to that user by default. If a person deploys prod, the jobs (which run
as the service principal) may not be able to read the notebooks under that folder. When the service principal
deploys (for example from CI, with its OAuth credentials), the root folder belongs to it, and the jobs can read
their own sources. When a person deploys, give the job identity `CAN_READ` on the bundle root:

```bash
ROOT=/Workspace/Users/<deployer>/.bundle/automated_uc_metric_views/prod
OBJECT_ID=$(databricks workspace get-status $ROOT -p <cli-profile> -o json | jq -r .object_id)
databricks permissions update directories $OBJECT_ID -p <cli-profile> \
  --json '{"access_control_list": [{"service_principal_name": "<job-sp-application-id>", "permission_level": "CAN_READ"}]}'
```

If the workspace already has the app, the schemas, the jobs or the Lakebase project, bind them to the
bundle before the first deploy. `databricks bundle deployment bind <resource-key> <resource-id>`
attaches an existing job by ID. Bind other resource types the same way when the CLI supports them.
Otherwise remove the duplicate from the bundle or rename it.

## 5. Grants and the Lakebase role

Run these once the app exists. Get the app service principal ID first:

```bash
databricks apps get <app-name> -p <cli-profile> -o json | jq -r .service_principal_client_id
```

Apply the system-table and catalog grants with the script:

```bash
python3 scripts/grant_identities.py \
  --profile <cli-profile> \
  --warehouse-id <warehouse-id> \
  --app-principal <app-sp-application-id> \
  --job-principal <job-sp-application-id-or-your-user-name> \
  --catalog <catalog> \
  --source-schema <source_catalog>.<source_schema> \
  --account-id <account-id> \
  --pii-group
```

Repeat `--source-schema` for each schema the app generates from. `--account-id` is for a job identity that is a
service principal (target prod), see below.

The script grants `USE CATALOG` on the output catalog and on `system`. The app service principal gets
`USE SCHEMA` on `system.query` and `system.billing`, and `SELECT` on `system.query.history`,
`system.billing.usage` and `system.billing.list_prices`. It gets no lineage grant: the app never reads
`system.access`. The job identity gets the same system grants plus `USE SCHEMA` on `system.access` and `SELECT`
on `system.access.table_lineage`, which only the adoption job reads. Each `--source-schema` gets `USE CATALOG`,
`USE SCHEMA` and `SELECT` for the app service principal and for the job identity (the job re-validates and
explains mined queries against its sources). The job identity also gets `BROWSE` on each source catalog, so it can read the `information_schema` metadata of those catalogs. Use `--dry-run` to print the statements first.

With `--account-id`, and a job identity that is a service principal, the script also makes the app service
principal a Service Principal User of the job identity (its access-control rule set). The app needs that role to
create discovery pipeline jobs that run as the job identity. Without it, the Default pipeline still runs, and
creating another pipeline fails with the Jobs API's permission error.

The role lets the app service principal create a job that runs as the job identity with any task, so the app
can act as the job identity, including reading the full query text. Anyone who can deploy the app's code
(`CAN_MANAGE` on the app) has that reach: give `CAN_MANAGE` on the app only to the people trusted with the job
identity. Leave out `--account-id` to keep the identities apart; the deployment then has the Default pipeline only.

With `--pii-group`, the script adds the job identity to the account group `databricks_pii_access`, so discovery
can read the query text. It changes nothing when the identity is already a member. It refuses a workspace-local
group of that name, which does not unmask the text, and reports a missing group: an account admin creates the
account group and assigns it to the workspace. Changing the members needs an account admin or a manager of the
group; otherwise the script reports the failure and an admin adds the member in the account console.

The script refuses `PUBLIC`, `users` and `account users` as principals. Pass `--allow-broad-principal` only when
you mean to grant to everyone. A statement the warehouse has not finished within the execute call is polled for
up to five minutes. If it is still running then, the script reports `TIMED_OUT` and counts it as a failure.

The script first reads `SHOW GRANTS ON CATALOG system`. When `account users` already holds `USE CATALOG`,
`USE SCHEMA` and `SELECT` there, every principal has the system-table access the script would grant, so it skips
those grants. Otherwise they need an account admin, or a principal with MANAGE on the `system` catalog: a
deployer who has neither gets `PERMISSION_DENIED` for them, and the script exits with status 1 after it has
applied the rest. Run it again as an account admin.

Then complete the grants that need an admin in the account console or by SQL:

1. Add the job identity to the account group `databricks_pii_access`, so statement text is readable. An account
   admin, or a manager of that group, can do it with the script's `--pii-group` (below).
2. Give the app service principal permission to query the model service `system.ai.claude-opus-5-5`
   (or the serving endpoint you chose).
3. Give the app service principal `BROWSE` on each source catalog, so it can read metadata without
   reading data.
4. For table-level instead of schema-level `SELECT` on the sources, grant `SELECT` on each source table to the
   app service principal and the job identity, and omit `--source-schema`. A metric view reads its sources with
   the privileges of its owner, which is the app service principal.

The job identity's Lakebase role needs no SQL. In prod the bundle creates it, and on every start the app grants it
`USAGE` on the app schema, `SELECT`, `INSERT` and `UPDATE` on the app's tables, and `USAGE` and `SELECT` on its
sequences. Only the app service principal can grant them, because it owns those objects. The app finds the role
from the run-as service principal of both jobs; when Postgres has no role of that name, the app log says
`No Postgres role <application-id>`. A dev deployment runs the jobs as the deployer, who owns the database, and
needs no grant.

The notebooks read, insert and update these tables (the upserts use `ON CONFLICT`, which needs `UPDATE`), and
they never delete from them. The id columns are serial, so the job needs `USAGE` on the sequences.

## 6. Open the app and set the output location

1. Open the app URL from `databricks apps get automated-uc-metric-views`.
2. On first visit, consent to the requested user scope (`sql`). The app needs it to check each caller's access.
   Identity and permission reads use the platform's default scopes and need no consent.
3. `scripts/install.py` sets the locations below. By hand, open **Settings** and set `output_catalog` and
   `output_schema`, and `staging_catalog` and `staging_schema`, to the deployed names: the catalog and the schema names from `databricks bundle summary -t dev`
   (`dev_<user>_...` in the dev target, the bundle variables in prod). The app's own defaults are `main`,
   `metric_views`, `main` and `automated_uc_metric_views_staging`. Discovery reads these settings when
   it starts, so a run with other values writes to other locations. Admins can set them through the API:

   ```bash
   curl -X PUT "$APP_URL/api/config" \
     -H "Authorization: Bearer $(databricks auth token -p <cli-profile> -o json | jq -r .access_token)" \
     -H "Content-Type: application/json" \
     -d '{"items": [{"key": "output_catalog", "value": "<catalog>"}, {"key": "output_schema", "value": "<output-schema>"}]}'
   ```
   The caller must be an app admin (a workspace admin or CAN_MANAGE on the app). Other callers get 403.
4. Optionally set the scope: `analysis_start_date` and `analysis_end_date` (default: the last 7 days),
   `default_catalog` and `default_schema` (limit discovery to one namespace, and resolve short table names in
   the mined SQL for the access gate; a short name the app cannot resolve is refused), `skip_catalog` and
   `skip_schema` (exclude namespaces such as generated outputs).

## 7. Verify the install

- `GET /api/health` returns `db=ok` and `db_config=ok`.
- `GET /api/config` loads without a Lakebase error.
- Start a discovery run from the Dashboard. The run reaches a terminal state and the Pattern Explorer
  lists candidate groups.
- Open a candidate group, generate a metric view, create it, validate it and finalize it. The metric
  view appears in the output schema with its consumer grants.
- On the Impact page, **Refresh now** completes and the usage state of the view is set.
- In `system.access.table_lineage` you can see reads of the metric view after a consumer queries it,
  with a lag of minutes to hours.

## 8. Configuration reference

Discovery settings are stored in Lakebase (`discovery_config`) and edited in **Settings**. Admins
change them. Keys marked "job" are sent to the discovery notebook on each run.

| Key | Default | Meaning |
|---|---|---|
| `analysis_start_date`, `analysis_end_date` (job) | last 7 days | Inclusive UTC date range of query history |
| `include_system_sources` (job) | `false` | Mine candidate groups that read `system.*` tables |
| `recency_half_life_hours` (job) | `auto` | Half-life of the recency weight. `auto` is half the window; a number sets hours; `0` or `off` disables decay |
| `min_duration_sec` (job) | `10` | Ignore queries faster than this |
| `min_frequency` (job) | `3` | Minimum runs of a query shape |
| `min_complexity` (job) | `2.0` | Minimum structural complexity of a shape |
| `min_daily_compute_waste_sec` (job) | `100` | Minimum daily cost (frequency-weighted duration) for a shape to enter the tree |
| `fp_tree_min_support` (job) | `2` | Minimum support in the FP-Tree |
| `top_patterns_limit` (job) | `0` | Cap on patterns kept after mining (`0` = no cap) |
| `output_catalog`, `output_schema` (job) | `main`, `metric_views` | Where metric views are created |
| `staging_catalog`, `staging_schema` (job) | `main`, `automated_uc_metric_views_staging` | Where discovery stages intermediate tables. Discovery caches its intermediate frames on serverless and writes them to `discovery_raw_history` and `discovery_parsed_unique` only when the cache is unavailable; `discovery_filtered_candidates` is always written. Partitions of runs older than the newest five are deleted after a successful run |
| `default_catalog`, `default_schema` (job) | empty | Limit discovery to statements that mention these namespaces |
| `skip_catalog`, `skip_schema` (job) | empty | Exclude these namespaces from discovery |
| `metadata_scope_mode` (job) | `observed` | `observed` loads metadata for objects seen in the workload; `broad` loads the whole scope |
| `metadata_observed_fallback_max` (job) | `50000` | Above this many observed objects, fall back to broad metadata |
| `join_cardinality_check` | `strict` | `strict` refuses a candidate with a join hop that is not many-to-one or cannot be verified; `warn` records warnings; `off` skips the check |
| `min_reads_per_day_for_materialization` | `5` | Views read less often than this get no materialization |
| `max_materializations` | `3` | Most grains planned for one metric view |
| `materialization_coverage_target` | `0.9` | Share of pattern weight the planned grains must cover |
| `max_refreshes_per_day` | `6` | Cap on planned refreshes per day |
| `llm_temperature`, `llm_max_tokens`, `llm_timeout_sec` | `0.1`, `4096`, `300` | Settings for the naming and generation model calls |
| `consumer_principals` | empty | Admin only. Comma-separated principals granted `SELECT` on each view the app creates, in addition to its creator. Each entry must be an email, a UUID or a group name. Consumers read the view with the app service principal's rights, so grant only principals allowed to see every source row the view exposes. A broad group (`account users` or `users`) is saved but flagged with a warning. Use account-level groups: workspace-local groups cannot receive Unity Catalog grants, and a refused grant is shown on the view for app admins (generic notice for other users) |
| `discovery_compute_mode`, `discovery_num_workers`, `discovery_cluster_node_type_id`, `discovery_existing_cluster_id` | `serverless`, `8`, empty, empty | Compute for the discovery job. Changing it updates the job |

`consumer_principals` is checked when you save it: an empty entry (a doubled or trailing comma) or a value that is not an email, a UUID or a group name is refused. Consumer groups must be account-level groups, because workspace-local groups cannot receive Unity Catalog grants.

The app keeps internal keys in `discovery_config`. `app_principal_ids` lists every service principal the app has run under; discovery never mines their statements, so a redeployed app does not count its old probes. `adoption_job_id` is the adoption job's id, which a scheduled discovery run uses to skip that job's statements and to start it at the end. `discovery_job_ids` lists every discovery job of the deployment (the bundle job and the pipeline jobs, kept after a pipeline is deleted); discovery and adoption skip their statements. The app writes them on start and when it starts a run. Like the consumer hash key, they are not editable and the app never returns them.

The discovery job also keeps `consumer_hash_key` in `discovery_config`: a random per-deployment key for the
consumer pseudonyms in consumption profiles. It is not an editable setting, and the app never returns it. Do not
change it by hand: a new key makes the stored consumer hashes stop matching.

Schedules:

- **Discovery pipelines**: Pipelines page (`/api/pipelines`). Each pipeline has its own copy of the discovery
  settings (taken from Settings when it is created, editable later) and its own schedule, paused until an admin
  resumes it. The Default pipeline is the bundle's discovery job. Every other pipeline runs on a job the app
  creates from it, with the same run-as service principal; a deployment whose jobs run as a user (target dev)
  has the Default pipeline only. A scheduled run registers itself in the run history (triggered by `schedule`),
  uses its pipeline's settings, and moves the analysis window to end on the run day with the same number of
  days. Runs of different pipelines mine in parallel and write candidates one at a time; each pipeline ages only
  the candidates it found.
- **Adoption schedule**: Settings, `POST /api/config/adoption-schedule`. Daily at 06:00 UTC by default
  (`0 0 6 * * ?`, UTC). The app's own **Refresh now** on the Impact page starts the adoption job at any
  time, and each discovery run starts it at the end.

Environment (set in `app/app.yaml` or by the platform from the resources):

| Name | Source | Meaning |
|---|---|---|
| `DATABRICKS_WAREHOUSE_ID` | `sql-warehouse` resource | Warehouse for app queries |
| `LAKEBASE_ENDPOINT` | `postgres` resource | Lakebase endpoint for state |
| `DISCOVERY_JOB_ID` | `job` resource | Discovery job |
| `ADOPTION_JOB_ID` | `adoption-job` resource | Adoption job |
| `LLM_ENDPOINT` | `serving-endpoint` resource | Serving fallback model |
| `LLM_PRIMARY_MODE` | `app/app.yaml` | `gateway` (default) or `serving` |
| `LLM_GATEWAY_URL` | `app/app.yaml` | Empty = this workspace's Unity Gateway |
| `LLM_GATEWAY_MODEL` | `app/app.yaml` | Gateway model, default `system.ai.claude-opus-5-5` |
| `LLM_GATEWAY_WORKSPACE_ID` | `app/app.yaml` | Optional `X-Databricks-Workspace-Id` header |
| `DISCOVERY_CLASSIC_SPARK_VERSION` | `app/app.yaml` | Spark version for classic discovery compute |
| `DISCOVERY_FIRST_ON_DEMAND` | `app/app.yaml` | Number of classic cluster nodes (driver first) that use on-demand instances when the rest are Spot. Default `1` protects the driver |

Optional runtime settings, not set by default: `CORS_ALLOW_ORIGINS` (comma-separated origins for
cross-origin use), `PG_POOL_MIN` and `PG_POOL_MAX` (database pool size), `AUMV_SQL_MAX_POLL_SECONDS`
(statement poll limit, default 600), `AUMV_JOIN_PROBE_TIMEOUT_SECONDS` (join uniqueness probe limit, default 60),
`AUMV_SCHEMA_CACHE_MAX_AGE_HOURS` (default 168),
`AUMV_CACHE_STALE_SECONDS` and `AUMV_CACHE_RUNNING_TIMEOUT_SECONDS` (dashboard cache), and
`DISCOVERY_LIST_CLUSTERS_MAX`, `DISCOVERY_NOTEBOOK_TASK_KEY`, `DISCOVERY_SERVERLESS_ENVIRONMENT_KEY`
(compute selection).

## 9. Upgrade

Pull the new version of the repository and rerun `scripts/install.py` with the same options. By hand:

1. Pull the new version of the repository.
2. Rebuild the frontend: `(cd app/frontend && npm ci && npm run build)`.
3. Validate and deploy with the same variables: `databricks bundle deploy -t <target> ...`, then
   `databricks bundle run automated_uc_metric_views -t <target>`.
4. Rerun `scripts/grant_identities.py` if the release notes list new system tables or grants.

The bundle is the source of truth for the jobs and the schemas. A deploy resets the bundle jobs to their
definitions. On start, the app re-applies the Default pipeline's schedule to the bundle job, and brings every
pipeline job in line with the bundle job (notebook path, parameters, run-as identity), keeping each job's own
compute. Set schedules and compute in the app, not in the bundle.

On start, the app creates the Lakebase tables a release adds and grants the job role access to them. Back up
the Lakebase project before an upgrade.

To reset the app state while keeping the settings, run `python3 scripts/truncate_discovery_data.py` with
`LAKEBASE_ENDPOINT` set to the Lakebase endpoint resource name. The script has no default endpoint and exits
with status 2 without one. Without `--yes` it is a dry run: it prints the endpoint and the row count of each
table and changes nothing. With `--yes` it empties every state table except `discovery_config` and
`discovery_pipelines` (the pipelines keep their jobs).
Truncating `mv_status` orphans tracking. The metric views that were created in Unity Catalog stay where they
are, but the app has no record of them, so it cannot validate, finalize or roll them back. Drop or
re-create those views in Unity Catalog yourself if they must go.

## 10. Uninstall

First delete the discovery pipeline jobs the app created (the bundle does not know them). The script lists them
by this deployment's tag; `--yes` cancels their runs and deletes them:

```bash
python3 scripts/delete_pipeline_jobs.py --app-name <app-name> --database <lakebase-database> --profile <cli-profile> --yes
```

Then destroy the bundle:

```bash
databricks bundle destroy -t dev -p <cli-profile>
```

Destroy removes the app, both jobs, the staging schema, the Lakebase database and, in prod, the job identity's
Lakebase role. Two resources are
protected by `prevent_destroy` and stop the destroy:

- the output schema (`metric_views`), because it holds your metric views and their materializations.
- the Lakebase project, because it holds the validation history and usage state.

To remove them, first drop the metric views you do not need, then set `prevent_destroy` to `false` in
[`resources/schemas.yml`](../resources/schemas.yml) and [`resources/lakebase.yml`](../resources/lakebase.yml),
and destroy again.

Destroy does not remove:

- metric views, materializations or tags that the app created in other schemas (they are in the output
  schema only, but you may have moved them);
- the grants you gave on system tables, catalogs and source schemas (the script in step 5);
- the account group membership of the job identity;
- service principals and their secrets.

## 11. Troubleshooting

**Statement text is `<REDACTED>`.** The reader is not an account admin and not in `databricks_pii_access`.
If the window has no readable statement at all, discovery stops with a `RuntimeError` that names the job
identity and the group. Add the job identity to the group (step 5, `--pii-group`). If only some statements are masked,
discovery mines the readable ones and continues. Migration rates on the Impact page count masked statements
as unknown, not as migrated. A view whose legacy statement texts exceed the 5000-text cap shows `partial` and no rate.

**Lineage is empty or lags.** `system.access.table_lineage` can lag by minutes to hours. The adoption job
falls back to query history when it cannot read lineage and marks the evidence as a fallback on the page.
Reads from the last hour may not appear yet.

**An OBO consent or scope error.** The app must be opened by each user at least once after a scope
change, so that the user consents. If a user sees "Your Databricks session token was rejected", sign in
again. The `user_api_scopes` in `resources/app.yml` must match what the code calls: `sql`, plus the identity and
permission reads that the platform grants by default. The app makes no Unity Catalog REST call with the caller's token.

**Permission error from the access gate (HTTP 403).** The response lists the source tables the caller
cannot read and the requirement: `SELECT` on each source table and `CAN_USE` on the warehouse. Ask the
owner for that access, or generate from a source the caller can read.

**The app answers 401 to a service principal, or its SCIM `Me` answers 403.** A service principal that calls
the app needs the `workspace-access` entitlement (and `databricks-sql-access` for the warehouse), in addition
to `CAN_USE` on the app. Without them the Apps proxy answers 401 with an empty body. Add them with the SCIM
`ServicePrincipals` PATCH API (`entitlements`), then retry. A user needs the same entitlements.

**Create or validation fails with a permission error on a source.** The app service principal needs
`SELECT` on the source tables (metric views read with the owner's privileges), and `BROWSE` for metadata.
Check the grants in step 5.

**`GENERATION_FAILED` with `JOIN_NOT_MANY_TO_ONE` or `JOIN_CARDINALITY_UNVERIFIED`.** The join key is not
unique in the joined table, or the probe could not verify it. Add a primary or unique constraint on the key,
or fix the join in the source SQL. `join_cardinality_check = warn` allows the DDL and records a warning.

**Model calls fail in a region without `system.ai.claude-opus-5-5`.** Set `LLM_PRIMARY_MODE` to `serving` in
`app/app.yaml`, set `llm_serving_endpoint` to an endpoint the workspace has, and redeploy. Naming and
generation then use the serving endpoint. The app also falls back to it when the gateway returns HTTP 400,
401, 403 or 404.

**Naming shows fallback names.** Names are written in the background by the app service principal, in
batches, when a group is first listed or opened. A group still shows a fallback name when the model call
failed. Retries wait for the cool-down period, then the app tries again. Check the app logs.

**Bundle deploy says a resource already exists.** Bind the existing resource (step 4) or remove it from the
bundle.

**`bundle deploy` fails with `Catalog 'main' is not accessible`.** Pass `--var catalog=<catalog>` (step 3).

**The database step fails with `role not found` or `spec.role expects ...`.** In dev, `lakebase_database_owner`
must be the owner role ID (a slug, not the email). List the roles and set it (step 4). In prod the owner is the job
role the bundle creates, `run_as_lakebase_role_id` (default `aumv-job`), never the application ID.

**A run fails with `does not have access to Databricks Workspace`.** The job service principal lacks the Workspace
access entitlement (step 4).

**A run fails with `permission denied for table` or `for sequence`.** The job role has no grant on the app's
tables. The app grants it on start: restart the app, and look for `No Postgres role` in the app log, which means
the job identity has no Lakebase role (prod creates it, step 3).

**`bundle validate` reports `no value assigned to required variable`.** Pass `warehouse_id`, and for prod
`run_as_service_principal_id`, with `--var`. Dev sets the run-as value to empty by design.

**`check_deploy_inputs.py` refuses the inputs.** It prints one line per problem: an empty warehouse id, an empty
or non-UUID run-as application ID, or a role ID that is not a slug.

**`bundle plan` reports a cycle between `resources.apps` and `resources.jobs`.** A job parameter must not refer to
the app's `service_principal_client_id`, because the app already refers to the job's id. The adoption job gets the
app name instead and resolves the principal at run time.

**Discovery run shows `pipeline failed (error_id ...)`.** The stored status is generic on purpose. The full
traceback is in the discovery job's run log, under that error id.

**The adoption run logs `Could not resolve the service principal of app`.** The job identity cannot read the app's
metadata. The scheduled run then counts the app's own reads as consumers. Discovery's hand-off still excludes them.

**`Settings` shows a different output location than the bundle.** Set `output_catalog` and `output_schema`
in Settings (step 6). The bundle does not write these values into the app.

**Dev target jobs do not run on schedule.** Development mode pauses the bundle jobs' schedules on deploy. The
app re-applies the Default pipeline's schedule when it starts (`databricks bundle run automated_uc_metric_views`);
resume the pipeline on the Pipelines page if it is paused. The adoption schedule is resumed in the Jobs UI.
