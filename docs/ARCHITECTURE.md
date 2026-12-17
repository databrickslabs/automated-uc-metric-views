# Architecture

This document describes how Automated UC Metric Views is built and why. For installation see
[INSTALL.md](INSTALL.md).

## 1. Components

| Component | Where | Role |
|---|---|---|
| Databricks App | `app/` (FastAPI backend, React frontend) | Operator control plane: settings, pattern explorer, generation, creation, validation, finalization, impact pages |
| Discovery jobs | `app/notebooks/run_discovery.py`, logic in `app/src/` | Mine query history into candidate groups, one job per discovery pipeline (the bundle job is the Default pipeline; the app creates the others from it, `app/src/pipeline_jobs.py`). Serverless or classic Spark. Deterministic: no model calls |
| Adoption job | `app/notebooks/refresh_mv_adoption.py`, logic in `app/src/adoption.py` | Reads how consumers use each finalized view, runs usage states, migration summaries and the check of the top legacy rewrites |
| Lakebase Autoscaling | PostgreSQL, schema `automated_uc_metric_views` | Durable app state: candidates, settings, workflow rows, validation results, usage history, activity |
| Unity Catalog | Output schema, staging schema, system tables | Metric views and their materializations; staging tables; `system.query.history`, `system.access`, `system.billing` |
| SQL warehouse | Statement Execution API | Generation checks, DDL, validation queries, equivalence probes, join uniqueness probes |
| Unity Gateway | `system.ai.claude-opus-5-5` (default) | Labels: display names, synonyms, comments, and group names. Serving endpoint fallback |

The discovery job never calls a model. Group names are written in the app, in the background, by the
app service principal.

## 2. Data flow

```
system.query.history ─► discovery pipelines ─► candidate groups (Lakebase: mv_candidates, metric_view_candidates,
                         (one job each)          and each pipeline's view of them in pipeline_candidates)
                                                 │
                         Pattern Explorer (app) ◄┘   names filled in the background by the app (LLM)
                                                 │
                       Generate (app, OBO access gate, SP metadata reads) ─► mv_status = PREVIEWING
                                                 │
                       Create (app SP DDL in output schema, consumer GRANTs) ─► metric view CREATED
                                                 │
                       Validate (caller OBO queries + warehouse) ─► validation_results
                                                 │
                       Finalize (owner or admin) ─► FINALIZED; linked patterns COVERED
                                                 │
            Later discovery runs: suppress or down-rank covered workload
            Adoption job: reads from system.access / system.query, writes usage states
```

Every workflow step is a separate action with its own status, so a failed create does not lose the
generated draft, and a validation can be run again without regenerating.

## 3. Mining algorithm

The discovery job turns query text into structural features, weights each shape by what it costs,
mines the shapes that repeat, and groups them into metric view candidates. The goal is to find groups
of queries that together burn compute and that one materialized aggregate could serve.

### 3.1 Query extraction and scope

- Reads `system.query.history` for the inclusive UTC date range (`analysis_start_date` to
  `analysis_end_date`, default the last 7 days).
- Filters by statement type, execution status, compute type, minimum duration and minimum length.
- Staging: the scoped rows and the parsed unique statements are materialized once per run. On serverless the
  DataFrame cache holds them; if the cache is unavailable, they go to the `discovery_raw_history` and
  `discovery_parsed_unique` staging Delta tables (partitioned by `run_id`). The filtered candidates always go to
  `discovery_filtered_candidates`. After a successful run, partitions of runs older than the newest five (ranked by
  `pipeline_runs.started_at`) are deleted from these Delta tables.
- Drops statements that read the app's own generated namespace (`skip_catalog` and `skip_schema` drop
  more namespaces after source resolution).
- Drops metric view statements, because a metric view is already served: statements that call `MEASURE()` or
  `AGG()` (`app/src/discovery_filters.py`, on the raw statement text), and statements that read a source whose table
  type is `METRIC VIEW`. A metric view is not an eligible source (section 3.8), so the source gate drops those statements.
- When `default_catalog` or `default_schema` is set, keeps only statements whose text mentions those
  names. Query history does not record the session's current catalog and schema, so this is a text
  heuristic.
- Statements with `UNION` or `UNION ALL` are parsed but not turned into candidates.
- Statement text must be readable. The job stops with an explicit error only when the window has no readable
  statement that passes the mining filters (statement type, execution status, compute, window and minimum
  duration) and some masked statement (`<REDACTED>`) does. Otherwise it mines the readable statements and skips
  the masked ones (see INSTALL, identities).

Metadata scope (`metadata_scope_mode`):

- `observed` (default): collects `catalog.schema.table` references from the filtered text and loads
  `information_schema` for those objects. With `default_catalog` set, it loads that catalog's
  `information_schema` in full, so the schema map is deterministic. No `%LIKE%` matching is used,
  because it can bind a bare name to the wrong schema. Above `metadata_observed_fallback_max` objects,
  it falls back to `broad`.
- `broad`: loads the configured `information_schema` scope.

If scoped statements exist but no metadata objects resolve, the job fails with a diagnostic instead of
returning an empty successful run.

### 3.2 Parsing and fingerprint

- Each statement is parsed with sqlglot in the Databricks dialect. `qualify` resolves columns to
  catalog, schema and table where the schema map proves the binding.
- Literals are replaced by placeholders. `region = 'AMER'` and `region = 'EMEA'` have one shape.
- The fingerprint is a SHA-256 of the normalized SQL. It is structural: aliases, literal values and
  CTE-versus-subquery spelling do not change it. Equal fingerprints stack their workload mass.
- If sqlglot cannot parse a statement, a regex normalizer produces the fingerprint, `parse_method` is
  `regex`, and lineage is absent. The statement is kept and marked; it is not dropped.

Normalization happens in three places:

| Layer | Normalized | Not normalized |
|---|---|---|
| SQL to AST | literals, aliases, CTE qualification, whitespace | none of the semantic parts below |
| AST to SPJG features | table names to full names, join kinds uppercased, GROUP BY sorted, predicate skeleton | table identity (`orders` is not `orders_v2`), aggregate function (`SUM` is not `AVG`), join kind (`INNER` is not `LEFT`), dimension column |
| Feature to trie key | feature strings as-is, ordered by `FEATURE_ORDER` (J, G, A, W, P) then alphabetically | |

### 3.3 SPJG features

Each shape becomes a feature vector:

- **J** (join and table): `J:table(catalog.schema.name)`, `J:join(INNER,table,ON:col)`. CTE aliases in
  joins resolve to the physical table.
- **G** (group): `G:dim(column)`. `GROUP BY ALL` dimensions are inferred from the outer select list,
  excluding aggregates and windows. Derived expressions are recorded for schema compatibility.
- A deterministic scalar GROUP BY expression, such as `date_trunc('MONTH', o_orderdate)` or a `CASE` bucket,
  is a keyed dimension `G:dim(o_orderdate#9407b8aa)`: the sorted base columns, then the same HMAC digest that keys
  derived measures, over the normalized expression with physical column qualifiers. Aliases, identifier case and
  spacing do not change the token; literals are hashed, so they never appear in clear. Its AST is recorded, so the
  generator emits the expression. An aggregate, window, subquery, UDF or non-deterministic function (`current_date`,
  `now`, `rand`, `uuid`) has no keyed token: it is `G:dim(EXPR(class))`, and the spine keeps it downstream.
- **A** (aggregate): `A:func(SUM,column)`, `A:func(COUNT_DISTINCT,column)`, or an expression measure
  `A:func(SUM,a+b#9407b8aa)`.
- **W** (window): `W:func(ROW_NUMBER,PARTITION:col,ORDER:col)`.
- **P** (predicate): `P:where(col=?)`, `P:where(col BETWEEN ?,?)`.

### 3.4 Measures

- A plain aggregate over a column keeps its name: `SUM(o_totalprice)` is `SUM,o_totalprice`.
- An expression aggregate is one measure over the whole formula. `SUM(l_extendedprice * (1 - l_discount))`
  is named by its base columns plus an 8-character hash of the formula, for example
  `l_discount+l_extendedprice#9407b8aa`. The hash is HMAC-SHA256 under a per-deployment key
  (`discovery_config.token_key`, created once by the discovery job and never returned to users), so a guessed
  literal cannot be checked against the name. Discovery and the app load the same key, so mined and recomputed
  names agree. Different formulas over the same columns get different names.
  Supported pieces: arithmetic, `CASE`, `IF`, `COALESCE`, `NULLIF`, `CAST` and scalar functions.
- `COUNT(DISTINCT x)` is mined as `COUNT_DISTINCT` and emitted as `COUNT(DISTINCT x)`. An expression
  inside works the same way. `COUNT(DISTINCT a, b)` is skipped, because it counts distinct pairs.
- Expressions with subqueries, windows, parameters or table-generating functions are skipped.
- In a multi-table expression every column must be qualified by its alias. An unqualified column is
  accepted only when metadata shows exactly one owning table.

**Measure scope rule.** Measures come from the outer query and from the CTEs and `FROM` or `JOIN`
subqueries that feed it. Aggregates inside scalar, `IN` or `EXISTS` subqueries are not mined
(`AGGREGATE_IN_SCALAR_OR_FILTER_SUBQUERY`). The aggregate inside a window such as `SUM(x) OVER (...)` is
not a measure (`WINDOW_FUNCTION_IS_NOT_A_MEASURE`); the window is kept as a W feature. A group aggregate
inside a window, such as `AVG(SUM(x)) OVER ()`, is still mined.

**Re-aggregation rule.** A CTE often pre-aggregates and the outer query aggregates again. A pair is
collapsed to one aggregate over the base column only when the result is the same: `SUM` of `SUM` gives
`SUM`, `SUM` of `COUNT` gives `COUNT`, and `MIN` of `MIN` or `MAX` of `MAX` keep their function. Nothing is
collapsed when a non-outermost SELECT uses `HAVING`, `LIMIT`, `QUALIFY` or `DISTINCT`, because those change
the rows. Other nested combinations, such as `AVG` of `SUM`, are skipped with
`NESTED_AGGREGATE_NOT_REAGGREGATABLE`. Generation never emits an aggregate nested in another aggregate.

**Skipped measures.** Each unmined aggregate is recorded with its SQL snippet and a reason, for example
`SUBQUERY_IN_AGGREGATE_ARGUMENT`, `WINDOW_IN_AGGREGATE_ARGUMENT`, `MULTI_COLUMN_DISTINCT_NOT_SUPPORTED` or
`UNATTRIBUTABLE_EXPRESSION_COLUMNS`. A skipped measure is never emitted; the rest of the group is.

**Composed ratio measures.** A projection that combines two or more aggregates, such as
`SUM(o_totalprice) / COUNT(*) AS aov`, is one composed measure. Its token is `compose#` plus 8 hex
characters of a keyed HMAC-SHA256 (the same token key as above) over the formula, with each aggregate written as its atomic measure. Accepted
operators: arithmetic, `NULLIF`, `COALESCE`, and `CASE` or `IF` around aggregates. A window, a subquery, a
plain column outside an aggregate, or a non-atomic component is skipped with a reason. A composed measure
is kept only when all its components are kept. Generation emits the components first and the ratio as
`MEASURE(component) / MEASURE(component)`, with the original formula and no added `NULLIF`. The planner
materializes the components, never the ratio.

### 3.5 Weighting and eligibility

Each fingerprint carries its frequency, a recency-weighted average duration, its distinct user count and
an effective frequency.

- `effective_freq = pow(min(frequency, 500), 0.7)`: a cap with diminishing returns, so one heavy caller
  does not drown out many callers.
- Recency weight `exp(-ln(2) / half_life_hours * age_hours)` is applied before aggregation.
  `recency_half_life_hours` defaults to `auto`, half the analysis window: the oldest query in a 7-day
  window weighs 0.25.
- Eligibility before the tree: `effective_freq * avg_duration_sec >= min_daily_compute_waste_sec`.

Pattern-level anti-bias:

- `diversity_factor = log2(distinct_users + 1)` (1.0 with no user data)
- `eff_freq_factor = total_effective_freq / max(total_raw_freq, 1.0)` when effective mass exists
- `anti_bias_factor = max(diversity_factor * eff_freq_factor, 0.1)`
- `compute_waste_sec` and `impact_score` are multiplied by this factor before ranking.

A single user's dashboard, however hot, needs real diversity or real per-query cost to rank high.

### 3.6 Feature ranking and FP-Tree

**Global ranking.** Each fingerprint with raw frequency `w` and `N` features adds `w * N` to each of its
features. Features that appear inside richer structures rank higher than the same feature alone. Features
below `min_support` drop out. Each vector is filtered to surviving features and sorted by global rank,
which maximizes prefix sharing. Ties break alphabetically.

**Tree.** The FP-Tree is built with weighted insertion, where weight is the raw fingerprint frequency.
The rank uses `frequency * N`; insertion does not, because node aggregates must reflect the real workload
mass. After infrequent subtrees are pruned, the top patterns are read at leaves and branch points, and
patterns are ranked by impact, then frequency, waste, complexity, depth and path. A strict prefix that
carries the same member queries as a longer pattern is dropped (`_dedup_prefix_patterns`), so only the
deepest representative remains. `min_depth=1` prevents "everything that touches table X" from becoming a
candidate.

**Parallel build (experimental).** `mining_parallel_workers` shards records by their first ranked feature,
so root subtrees are disjoint, builds sub-tries in parallel and merges them in sorted shard order. All
workers share one global rank, and node aggregates are sums and list extensions, so the result is the
same as the single-process tree. The default is `1`: on modest corpora the process overhead outweighs the
gain.

Why FP-Tree rather than Apriori or sequence mining: the input is a set of co-occurring features with no
meaningful order, and the tree gives the prefix sharing needed to read shared structure directly. Apriori
would generate candidates combinatorially on wide vectors.

Why a structural hash rather than tree-edit distance or plan signatures: after literal replacement,
equivalent shapes are byte-equal, so grouping is a hash lookup. Plan signatures depend on optimizer choices
that change across runtime versions and statistics, and the plan is not available in query history. EXPLAIN
is used later, at validation, to confirm rewrites.

### 3.7 Weighted feature consensus

A pattern's features are chosen by weighted support: each member fingerprint votes with its workload weight
(`support_weight(effective_freq, frequency)`). The base threshold is `max(1.0, total_weight * threshold)`.

| Feature type | Threshold | Reason |
|---|---|---|
| J (join and table) | 55% | Joins define what the view is |
| G (dimension) | 20% | Dimensions vary within a cluster |
| A (measure) | 20% | Measures vary within a cluster |
| W (window) | 35% | Significant but not universal |
| P (predicate) | 35% | Varies with parameters |

For G and A, a bootstrap stability term can be added: the selection score is
`support_ratio + stability_weight * (bootstrap_stability - 0.5)`, kept when it reaches the threshold.
Bootstrap replays resample member queries with the same weights. It is off by default
(`feature_support_bootstrap_n = 0`); the tuned value is `50`, with `feature_support_stability_weight = 0.15`
and `feature_support_adaptive_types = G,A`.

Quality fallback: if every selected measure is an expression, atomic measures from the ordered list are
added. If every selected dimension is a downstream expression (`EXPR(class)`), business-key dimensions are
added. Keyed expression dimensions (`date_trunc`, `CASE`, `COALESCE`) are ordinary dimensions for this rule.

The selected features and their weights are stored as `feature_support` on `mv_candidates`.

### 3.8 Semantic grouping

Patterns with the same semantic surface merge into one candidate group. The surface is the source table
set, the join graph and the dimension grain. Each group gets a deterministic `group_signature`, so re-runs
on the same workload produce the same IDs.

Rules:

- Sources must be base tables (managed or external), views (including views on views), materialized views,
  streaming tables or system tables, with a three-part name. Foreign tables are refused (`NON_BASE_SOURCE_OBJECT`;
  the group is `INVALID`). Metric views are not sources: they are already served, so statements that read one are
  not mined (section 3.1). CTE and subquery aliases are not sources. A view is an opaque source for mining and
  generation: its output columns are the fields, and the spine is built on the view. It is read through the tables
  behind it only for validation, refresh planning, staleness and the policy check (section 5,
  `app/src/view_resolution.py`).
- `system.*` tables bypass the funnel scope check, but groups that read them are excluded unless
  `include_system_sources` is true, because system-table rows are filtered per invoker.
- Dimensions must exist as columns on the sources when metadata is available. Measures must be atomic
  (plain, `COUNT_DISTINCT`, or expression) for `SUM`, `AVG`, `MIN`, `MAX`, `COUNT` or `COUNT_DISTINCT`.
  `SUM` and `AVG` arguments must be numeric.
- Per-group support payloads (`dimension_support`, `measure_support`) are stored for audit.

### 3.9 Join key attribution

For each equality in a join condition, the key column is attributed to the alias and table it came from
(`app/src/join_key_attribution.py`). Attribution works per alias, so self-joins stay two sides.

| Resolution | Meaning |
|---|---|
| `qualified` | Qualified, and the alias is in scope |
| `metadata_unique` | Unqualified, and exactly one in-scope table owns the name |
| `ambiguous` | Two or more in-scope tables (or two aliases of one table) own the name |
| `unresolved` | The qualifier is not in scope, or no in-scope table owns the name |

The predicate takes the weaker of its two sides. An ambiguous or unresolved key produces no DDL; the
candidate is marked `GENERATION_FAILED` with a diagnostic such as `ambiguous join key custkey between orders,
customer`. Attributions are staged per predicate per query, and a per-group rollup is stored in
`metric_view_candidates.join_attributions`, which the generator uses as the join edges. Self-joins are
refused by the generator with `SELF_JOIN_NOT_SUPPORTED`.

### 3.10 Join cardinality guard

A metric view joins each dimension to the source as `source.<fk> = <alias>.<key>`. That is correct only when
the joined key is unique. Before any DDL, every hop, including nested snowflake hops, is checked
(`app/src/join_cardinality.py`):

1. A primary key or unique constraint whose columns are exactly the join key proves uniqueness.
2. Otherwise an exact probe on the warehouse looks for a duplicate key tuple among non-null rows. The probe scans
   the joined table (or view), so it is cancelled after 60 seconds (`AUMV_JOIN_PROBE_TIMEOUT_SECONDS`). A probe
   error or timeout leaves the hop unverified, and the message suggests declaring a PRIMARY KEY or UNIQUE
   constraint, which skips the probe.

Results are cached per table and key within a generation. Each hop also gets a direction from uniqueness on
both sides (`hop_direction`, `classify_joins`):

- `many_to_one`: the joined key is unique. This is the usual lookup.
- `one_to_many`: the joined key repeats, but the source-side key is unique, so the joined table is a fact table
  for the source. The view declares `cardinality: one_to_many` on that join (section 4, grain rules).
- `many_to_many`: neither side is unique. Refused.

`join_cardinality_check`:

- `strict` (default): a many_to_many or unverified hop refuses the candidate (`JOIN_NOT_MANY_TO_ONE` or
  `JOIN_CARDINALITY_UNVERIFIED`, shown as `GENERATION_FAILED`).
- `warn`: DDL is allowed and the same diagnostics are recorded as warnings.
- `off`: no check.

**INNER hops.** When the mined join is INNER, a probe (`LEFT ANTI JOIN` from the source to the joined table)
looks for source rows with no match. The view uses LEFT OUTER joins, so those rows stay and their totals fall
under an empty (NULL) value of the joined dimensions. Orphans produce the warning `INNER_JOIN_SEMANTICS`, which
is recorded with the other generation warnings. The probe is not run for nested hops, or when the guard is off.

### 3.11 Suppression and lifecycle

Solved workload is suppressed in two ways:

- **Exact:** patterns whose IDs are in a finalized view's `linked_pattern_ids` are removed before merging. A
  pattern linked to a `FINALIZED` view is not offered again until that view is rolled back (or otherwise leaves
  `FINALIZED`). Suppression by finalized views is intended.
- **Semantic:** each merged group is compared with the finalized coverage snapshots. Full suppression needs
  positive rewrite evidence (sampled `EXPLAIN EXTENDED`). Otherwise the group is down-ranked, not hidden.

Candidate lifecycle, per discovery pipeline (`app/src/pipeline_lifecycle.py`). Each pipeline keeps its own view of
every candidate it found in `pipeline_candidates`: when it last saw it, how many of its runs missed it, and its
metrics. A run ages only its own pipeline's memberships:

- `ACTIVE` becomes `STALE` after two missed runs.
- `STALE` becomes `ARCHIVED` after five missed runs.

Patterns and groups follow the same rule. The candidate's own state is then the best state across the pipelines
that track it (`ACTIVE` over `STALE` over `ARCHIVED`), so a narrow pipeline never ages the candidates of a wider
one. `COVERED`, `FINALIZED` and `INVALID` are never changed by the lifecycle. A candidate that reappears returns
to `ACTIVE`. Transient disappearance does not churn the list. Deleting a pipeline archives the candidates no other
pipeline tracks.

Runs of different pipelines mine in parallel. The candidate writes and the lifecycle run under a Lakebase advisory
lock, one run at a time, after the Spark work of the run; the wait and hold times are in `pipeline_runs.stats`.

## 4. Generation

Generation runs in the app, as the caller's request, with the app service principal doing the work.

The app creates one kind of object: a Unity Catalog metric view (`generation_type` `METRIC_VIEW`). Materialization
is the metric view's own `materialization` block, checked like the rest of the YAML. The app never generates or executes
an LLM-authored `CREATE MATERIALIZED VIEW` statement. Generate refuses `generation_type` `MATERIALIZED_VIEW` with a 400.
A row with that type cannot be created or have its DDL edited (409, "only metric views are supported; regenerate as a
metric view"). An admin can roll one back, which drops the materialized view.

1. **Access gate.** Before anything runs as the app service principal, the caller's token probes every table
   the view reads with `SELECT 1 FROM t WHERE 1 = 0`: the stored sources, the `J:table` features and the tables
   in the mined SQL (short names resolve with `default_catalog` and `default_schema`), and on create and DDL
   edit, every source and join in the edited YAML. A 403 lists the tables the caller cannot read. The gate
   fails closed: an empty set, or a table the app cannot name, is refused. Edited YAML must use three-part
   names for sources and joins, and its expressions must be plain SQL (no subqueries, table references or
   `SELECT`).
2. **Spine.** The query spine (sources, joins, dimensions, measures) is extracted from the group. Column
   lineage is resolved in three tiers: sqlglot `lineage()`, a CTE select-list walk with cycle and depth
   guards, and graceful degradation with a lower `resolution_quality`. Table aliases map to physical names
   through the AST, so the YAML does not hard-code customer names.
3. **Field map.** Each mined dimension and measure maps to one metric view field. The map is stored with
   the view, so later validation and adoption can trace a field back to its pattern. Plain columns in the
   group's WHERE predicates are dimensions too (named after the column, commented "Filter column observed in
   mined queries"), so the rewriter can map a query's filter onto the view. A filter column is added only when
   the chosen source or one of its joins owns it. The materialization planner keeps these dimensions as grain
   candidates, and a raw TIMESTAMP filter blocks the member from materialization.
4. **YAML.** The metric view YAML is built from the spine by code. Expressions are never generated by the
   model. The YAML follows specification 1.1 for agent metadata: `display_name` and up to 10 `synonyms` for
   each dimension and measure, each limited to 255 characters. Generation and naming call the model only
   for display names, synonyms and comments.
5. **Materialization.** The planner's plan is attached to the YAML only when eligible (section 6).

**Grain rules (`app/src/measure_grain.py`).** A join that repeats source rows (one_to_many) can change a total
when a measure is read on the source side of the wrong table. Source choice therefore checks every candidate
source against these rules, and the fields it cannot serve are refused with a reason:

- dimensions and filter columns come from the source or from many_to_one lookups; a one_to_many table cannot be
  grouped by (`FAN_OUT_DIMENSION`). An expression dimension follows the same rule: `date_trunc('MONTH',
  lineitem.l_shipdate)` on a one_to_many table is refused;
- a measure on the source is always allowed;
- a measure on a one_to_many table is allowed and emitted with `cardinality: one_to_many` and dotted paths
  (`lineitem.l_extendedprice`, `orders.lineitem.l_extendedprice`). Each aggregation reads one table only;
- a measure on a many_to_one lookup is allowed only for `MIN`, `MAX` and `COUNT(DISTINCT)`; anything else is
  refused with `FAN_OUT_MEASURE` and the hint to create the view with that table as source;
- a measure that reads a one_to_many table on a warehouse below DBR 18.1 is refused with
  `ONE_TO_MANY_UNSUPPORTED`. The warehouse version is read once per generation (`SELECT current_version()`); a
  DBSQL warehouse reports `dbr_version` null, so it is judged by `dbsql_version` (see `measure_grain.py`);
- a column that two joined tables own, with no alias, is refused as `AMBIGUOUS_OWNER`;
- a composed ratio whose component was refused is dropped with a reason.

A one_to_many join must have only one_to_many joins below it, and a many_to_one join only many_to_one ones.
Hops that break that rule are removed with their fields. A one_to_many join that no kept field reads is not
emitted. Source choice ranks the candidates by the member impact they serve in full (when member grains are
given, from the workflow), then by the number of kept measures and dimensions, then by the existing order.
Each kept field carries its owner table and grain into the field map (`owner_table`, `grain`).

Refusals and INNER warnings are recorded as generation warnings. CREATE falls back once when the warehouse
rejects a one_to_many join: the view is created again without those joins, the measures that read them and
the materialization block, and the reason is kept in the plan (`MV_ONE_TO_MANY_DROPPED`).
6. **Preview.** The draft is saved as `mv_status = PREVIEWING` with the DDL, the YAML, the plan and any
   diagnostics. Editable before create. Owners and admins can change the refresh schedule and the DDL.

Create runs its checks again, because the catalog can change between preview and create: the owner-or-admin
and status checks, the strict DDL target and YAML checks, the source access gate on the stored and edited
sources, and the binding of the edited YAML against current column metadata. Then it runs a warehouse preflight
and a compile probe (group-based views validate against the catalog first), executes
`CREATE VIEW ... WITH METRICS`, publishes UC tags and the comment, and grants `SELECT` to the creator and to
`consumer_principals`. A failed consumer grant leaves the view in place and reports `CONSUMER_GRANT_FAILED`;
the warehouse error text of that grant is shown to admins only.

Group naming (display names and descriptions of candidate groups) is deterministic at discovery, using the
main table name and the top measures and dimensions, and recorded as `naming_source = fallback`. The app
replaces fallback names in the background, in batches, with the app service principal through the gateway,
when a group is first listed or opened. Named rows are marked `naming_source = llm` and are not overwritten
by later discovery runs. A claim lease prevents two workers naming the same group, and a failed batch cools
down before retry.

Composed measures appear in the Explorer as `ratio: SUM o_totalprice / COUNT *`.

### View names, body limits and the YAML rules

- A view name belongs to one live row (any status but `REJECTED`) and to the Unity Catalog object of that name.
  Generation picks a free name. When a live row or an existing object already uses the name, the view gets a
  numeric suffix (`_2`, `_3`, ...) and its DDL target changes to match. The YAML body is not touched.
- Create refuses with 409 when another live row uses the name, or when an object of that name exists that this
  row did not create. This applies to admins too. "Created by this row" means the status is `CREATED`,
  `VALIDATED`, `FINALIZED`, `VALIDATION_FAILED` or `NOT_VALIDATED`, or the activity log records this row's
  `MV_CREATED` event (a DDL edit moves a created row back to `PREVIEWING`, and its view still exists). A failed
  name lookup is a refusal, never an overwrite.
- Rollback drops the object only when this row created it and no other live row uses the name. Otherwise the row
  is marked `REJECTED`, the object stays in place, and the response says `dropped: false`. The check is by name:
  an object of that name that someone else created in the meantime is dropped with it (accepted residual, see
  section 9).
- Body caps: generate requests are 16 KB at most; create and DDL edit requests are 64 KB at most (HTTP 413 above
  that). The DDL text itself is checked against the same 64 KB limit before it is parsed. Every mutating `/api`
  request must send `Content-Type: application/json` (415 otherwise: a cross-site HTML form cannot send it), and
  its body is read with a byte cap while it arrives (413 as soon as the running total passes the cap: 256 KB for
  any route, and the smaller route caps above).
- Live previews: a candidate or group has at most 10 live preview rows (`PREVIEWING` or `GENERATION_FAILED`) across
  all users. An eleventh generate is refused with 429. A caller who already has a live row regenerates into that
  row (same id, and its own name is not counted as taken), so retries do not use up name suffixes.
- The YAML body refuses anchors, aliases and merge keys (`<<`), and it refuses unknown keys at every depth:
  items (dimensions, fields, measures); join entries (`name`, `source`, `on`, `using`, `cardinality`, `joins`,
  `rely`); `rely`, which takes only `at_most_one_match`; window entries (`order`, `range`, `semiadditive`,
  `offset`); `materialization` (`schedule`, `mode`, `materialized_views`); and each materialized view (`name`,
  `type`, `dimensions`, `measures`, `cluster_by`, `partition_by`). `using` takes simple column names only.
- Group names from the LLM are written from literal-masked example SQL. A name or description that repeats a
  literal from the SQL is dropped, and the deterministic name stays.

## 5. Validation

Validation checks that the metric view answers the example queries the same way the original query does.
It runs as the caller, on the warehouse. Up to 50 member examples are fetched and all of them are rewritten first (no
warehouse cost). At most 10 of the rewritable ones run, chosen greedily for new field coverage: the most unseen measures
first, then the most unseen dimensions, then the better fit with the group's consensus. Refused examples (`NOT_COVERED`,
`ORIGINAL_FAN_OUT`) are recorded, at most three, and never run.

1. **Rewrite.** The original is normalized, then rewritten to `SELECT dims, MEASURE(m) ... GROUP BY ALL`, keeping the
   literals. Normalization (`app/src/query_normalize.py`) qualifies the columns with the catalog, merges the CTEs and
   derived tables that are safe wrappers (plain projections, filters and joins, lifting their WHERE clauses) and
   resolves `GROUP BY ALL` and ordinals. A CTE or derived table that stays a source is `NOT_COVERED` with the
   reason (pre-aggregated, LIMIT, window, DISTINCT, UNION, or `SELECT *` without the table columns in the catalog).
   Each metric view stores its scope (`mv_status.view_scope`, built from the YAML by `field_map.build_view_scope`:
   the source, the join tables and the join keys). The original's tables and join keys must all be in that scope,
   or the query is `NOT_COVERED` ("query reads tables or joins the metric view does not have"). A view without a
   stored scope is rewritten with the scope not checked, and the result says so.
   ORDER BY, LIMIT and OFFSET stay in the snippet: an ordinal or output alias as is, an aggregate as its projected
   MEASURE alias (`ORDER BY on an aggregate that is not projected` otherwise), a dimension as its name.
   HAVING stays too: each aggregate reads its measure as `MEASURE(name)`, whether the query projects it or not
   (an aggregate the view does not have is `NOT_COVERED`), a composed expression that the query projects reads its
   composed measure, and a grouped column or expression reads its dimension. A subquery or window in HAVING is
   `NOT_COVERED`. HAVING aggregates count in the fan-out check below.
   ROLLUP, CUBE and GROUPING SETS are `NOT_COVERED`. Composed ratios map to `MEASURE(name)`.
   A global aggregate (no GROUP BY) rewrites to one `MEASURE` row, and
   `COALESCE(<aggregate>, <literal>)` keeps the COALESCE around the `MEASURE`. COUNT of a non-null literal is
   `COUNT(*)`, so `COUNT(1)` and `COUNT(*)` share one token.
   **Fan-out originals.** When the original sums, averages or counts (not DISTINCT) a column of a table that is the one
   side of one of its joins (the view's `one_to_many` cardinality, or a lookup), the original counts that table's rows
   several times. The rewrite is `ORIGINAL_FAN_OUT`: the corrected SQL and an explanation. It is not compared.
2. **Compare.** The original runs pinned to the Delta versions it reads (`VERSION AS OF`, set on the parsed
   query), the rewrite runs too, and the results are compared without regard to row order. A view has no Delta
   history: it is expanded, recursively, from `DESCRIBE TABLE EXTENDED ... AS JSON` (`view_text`, qualified with
   `view_catalog_and_namespace`), and the versions of the tables behind it are watched instead (`source_versions`
   lists them). A materialized view has no Delta history either: its `refresh_information.last_refreshed_at` is
   watched (`source_refreshes`). A streaming table has versions but refuses `VERSION AS OF`: a pinned run that fails
   runs again unpinned, and the versions read before and after still prove both queries read the same data. A source
   with no marker at all (unreadable definition, table-valued function, foreign data behind a view) runs the pair
   twice and needs identical results (`unpinned_sources`). Both sides run
   without ORDER BY, LIMIT and OFFSET, so the comparison is on the full result set. A top-N snippet therefore agrees
   with the original except for ties at the cut-off, and the outcome carries that note. Numbers match
   within a relative tolerance of 1e-6, NULL matches NULL, and text must match exactly. If a source changed
   during the run, the run repeats once, and a second change gives `INCONCLUSIVE_DATA_CHANGED`.
3. **Size.** Results above 10,000 rows are `NOT_COMPARABLE_TOO_LARGE`, not a pass. With `full_compare: true` (the
   "Run full check" button) such an example is compared by one statement with no row cap: a FULL OUTER JOIN on the
   grouping keys counts the groups on each side and the differing groups (a second query returns up to ten of them
   only on a mismatch). A timeout is `INCONCLUSIVE`.
4. **Materialization.** After a successful refresh, `EXPLAIN` on the rewrite shows which materialization served
   it (`served_by`). A mismatch from a materialization older than the latest source change is
   `STALE_MATERIALIZATION`: refresh and validate again.
5. **Totals check.** Every atomic measure is compared with the same aggregate on its own table, one pinned pair per
   table (`run_totals_check`, same version pinning and row limits as the examples). Source-owned measures run
   `SELECT <aggregate> FROM <source>`. A single-level `one_to_many` measure runs on its own table, restricted to the
   rows that have a matching source row (`WHERE EXISTS (SELECT 1 FROM <source> ...)` on the view's join keys). Composed
   measures, lookup measures, nested `one_to_many` measures and measures on a table behind a row filter or column
   mask are not checked (the verdict says why). A total that differs is a `MISMATCH` (it catches fan traps the static
   rules missed). A total that differs because a materialization is older than the source is `STALE_MATERIALIZATION`.
   The stored copy keeps the verdicts; the aggregate values are shown to admins only.

Per query the outcome is `MATCH`, `MISMATCH`, `NOT_COVERED`, `ORIGINAL_FAN_OUT` (recorded, not compared; it counts as
neither a match nor a mismatch), `NOT_COMPARABLE_TOO_LARGE`, `INCONCLUSIVE_DATA_CHANGED`, `INCONCLUSIVE_EMPTY`,
`STALE_MATERIALIZATION` or `ERROR`, with a reason, the rewritten SQL and, for admins only, a sample of differing rows.
A mismatch on a query with inner joins comes with a hint, because metric view joins keep unmatched rows.

**Proof per field.** A dimension is proven by a `MATCH` example that groups or filters by it (GROUP BY, or WHERE in
the rewrite). A measure is proven by a `MATCH` example that uses it, or by its own totals `MATCH`. A composed measure
is proven by a `MATCH` that uses it, or when all its component measures are proven. `ORIGINAL_FAN_OUT`,
`NOT_COVERED` and the other non-match outcomes prove nothing. The summary lists `validated_measures`,
`unvalidated_measures`, `validated_dimensions`, `unvalidated_dimensions` and `field_coverage` (per field: how it is
proven, and which example number).

**Status.** The view status follows these rules:

| Status | Rule |
|---|---|
| `VALIDATION_FAILED` | any `MISMATCH`, in an example or in a totals check |
| `VALIDATED` | at least one example `MATCH`, every measure proven, every dimension proven |
| `PARTIALLY_VALIDATED` | at least one example `MATCH`, every measure proven, some dimensions not proven |
| `NOT_VALIDATED` | otherwise; the summary reason lists the unproven measures and why |

A view with no stored scope reads its scope from the stored DDL when validated, and the summary says so
(`scope_derived`).

**Reasons and errors.** A stored or returned reason is generic: `query failed`, `permission denied`,
`SQL does not parse` or `re-check failed`, followed by an `error_id`. The warehouse or driver text is logged on the
server under that id. Admins read the detail in the app logs. Other users see the generic reason and its `error_id`.
A stored reason without an `error_id` (a structural mismatch, for example) shows the generic failure text. The live
caller of a validation sees the structural reason (counts and column names) but no sample rows.

Finalize of a `VALIDATED` view is direct. A `PARTIALLY_VALIDATED` view needs `acknowledge_unvalidated_dimensions: true`
from the owner or an admin; without it the response is a 409 that lists the unproven dimensions, and the activity log
records `MV_FINALIZED_PARTIAL` with the dimension list. `NOT_VALIDATED` and `VALIDATION_FAILED` need the admin force with
a written reason (`MV_FINALIZED_FORCED`). Finalize freezes the coverage snapshot with the proven fields only, in the
feature token format discovery compares with. A linked pattern becomes `COVERED` only when its own example `MATCH`ed,
or when its source tables, dimensions and measures are all proven. Later discovery runs use this coverage (section
3.11). Discovery accepts both `VALIDATED` and `PARTIALLY_VALIDATED` finalized views in its coverage gate.

**Stream workers.** Generate, create and validate run in NDJSON stream workers. A process runs at most 8 at once,
and one user at most 2; a request over either cap gets HTTP 429. The JSON form of generate, create and validate
holds a slot for the request, so it counts against the same caps. A worker holds its slot until its thread exits,
and a stream that never starts its body releases its slot when its response ends.
A client disconnect cancels generate and validate: the LLM retries stop, and validation statements are cancelled
on the warehouse. **Create is not cancellable.** Once its DDL starts, a disconnect does not stop it, and the
worker runs to the end of the create.

## 6. Materialization planner

A metric view with no materialization gives no speedup and refreshes nothing, so the planner decides from data
the discovery run already collected.

**Eligibility.** No materialization for `system.*` sources, for sources with row filters or column masks
(`information_schema.row_filters` and `column_masks`; for a view, on the tables behind it; the check fails closed:
an unreadable policy table is `policy_unreadable` and a view that cannot be expanded is `view_unresolved`), or for patterns read fewer than
`min_reads_per_day_for_materialization` times a day. If the warehouse rejects the materialization at create,
the view is created without it and the reason is kept.

**Grains.** Each pattern asks for a set of dimensions and measures. A grain that is a superset of several
patterns serves them by rollup, only when every measure is additive (`SUM`, `COUNT`, `MIN`, `MAX`) and every
join is many-to-one. `COUNT(DISTINCT)`, `AVG` and other non-additive measures need an exact grain match. Raw
`TIMESTAMP` dimensions are not materialized. Grains are added by weight (frequency times average duration)
until they cover `materialization_coverage_target` of the weight, or `max_materializations` is reached.
A one_to_many join forces exact matches for every member: the engine aggregates that table on its own, and a
view with one_to_many joins is materialized on exact grains only.

**Schedule.** The schedule follows how the source changes and when consumers read:

- Sources that change about daily or slower: one refresh shortly after the usual update time (90th percentile
  update hour plus 30 minutes). If consumers usually read earlier, the refresh moves before their first reads
  when the update time allows it.
- Sources that change more than once a day: a refresh one hour before each consumer read peak, as a CRON hour
  list. If there are more peaks than `max_refreshes_per_day`, the schedule becomes an interval equal to the
  median gap between read bursts, clamped to 1 to 24 hours.
- No usable source history (unreadable history, or a view whose tables cannot all be read): one refresh a day,
  before the first reads. A view's history is the combined history of the tables behind it; a materialized view's
  history is its completed refreshes in `event_log(TABLE(...))`, readable by the pipeline owner only (otherwise
  unknown).

Schedules are `every N hours` or `CRON '<quartz>' AT TIME ZONE 'UTC'`, and the planned refreshes per day never
exceed `max_refreshes_per_day`. The adoption job only reports the recommended schedule. It never runs `ALTER`.

## 7. Adoption monitoring

The adoption job runs daily at 06:00 UTC, at the end of each discovery run, and on demand from the Impact page.
It covers the last 30 days.

**Reads.** Queries that read a finalized view, found in `system.access.table_lineage` (direct access to the
view or its sources) and joined to `system.query.history` on the statement ID. Excluded from the reads:
the source-access probes (recorded as `access_probe` events) and the statements the app issued; the statements issued
by the discovery jobs and by this adoption job, matched by `query_source.job_info.job_id` (the bundle passes both bundle
job ids, and `discovery_config.discovery_job_ids` lists the pipeline jobs);
and the app's service principal and this job's identity by name, the identity only when it is a service principal
(a UUID, or a value with no `@`). A human deployer's own reads count as consumer reads.
Reads by a pipeline (a materialization refresh: lineage `entity_type` containing PIPELINE) are not consumer or legacy
reads. A statement that reads several columns or sources of a view counts once for that view. Lineage can lag by minutes to hours. If lineage cannot
be read, the job falls back to query history with a match on the full three-part view name and marks the
evidence as a fallback.

**Stored SQL.** Legacy statements in the summary (`top_legacy`) are literal-masked when the job stores them, so a
raw statement never reaches `mv_status.adoption_summary`. The API also masks every SQL field in the summary for
non-admins, which covers stored rows that still hold raw text. The job runs `EXPLAIN` only on mined text that sqlglot reads
as one `SELECT` or `WITH ... SELECT`, and only when it reads nothing but the view and its source tables. It
re-validates a mined query only when every table the query reads is one of the view's own source tables.

The read gate fails closed. It refuses a statement that calls a table-valued or external-read function
(`read_files`, `read_kafka`, `http_request`, `remote_query`, `vector_search`, `ai_*` and similar), any unknown
function, a `LATERAL`, or any table outside the allowed set, including tables in subqueries and CTE bodies. A
CTE over an allowed table passes.

**Usage states**, written per view:

| State | Rule |
|---|---|
| `NEW` | Finalized less than 7 days ago, no reads yet |
| `ACTIVE` | A read in the last 7 days |
| `AT_RISK_UNUSED` | No read in 7 days, but a read in 30 days; or finalized 7 to 30 days ago with no reads |
| `UNUSED` | No read in 30 days and finalized more than 30 days ago |
| `REGRESSED` | The periodic re-check (every 7 days) of an example query returned a mismatch. A re-check that cannot run keeps it for 7 days after the last mismatch |
| `UNKNOWN` | No readable evidence source; or `REGRESSED` with no conclusive re-check for 7 days (it stays until a re-check returns MATCH, which clears it, or MISMATCH, which sets REGRESSED again) |

**Migration rate** is `view reads / (view reads + legacy statements the view could serve)`. A legacy statement
is a direct read of a source table that the view covers, and its text must be visible. Masked text is counted as
unknown, not as migrated or not migrated. Legacy statements are counted over the whole 30-day window, one entry
per distinct statement text, weighted by how many statements ran it. The job keeps the 5000 most frequent texts per
source table. A view with more distinct texts than that is `partial` and has no rate. The page lists the top legacy consumers with the `MEASURE()` SQL to
copy, each with its verification (below).

**Snippet verification.** The job checks the top `TOP_LEGACY` (5) legacy statements of each view, by count, against
their rewrites. The check is the Validate equivalence test (`run_equivalence`, default row limit) and runs only on
entries whose rewrite is `REWRITTEN`:

- The legacy text (unmasked, in the job only) may read only the view's own source tables, and the rewrite may read
  only the view. These are the same guards as the weekly re-validation. A refusal is not run and gets outcome null
  with a plain reason, such as `original query reads tables outside this view; not verified`.
- `ORIGINAL_FAN_OUT` entries are never run. Their rewrite is the corrected query, and its results differ from the
  original by design. The entry gets outcome `ORIGINAL_FAN_OUT` and the rewriter's reason.
- `NOT_COVERED` entries get no verification (`verification` is null).
- At most `VERIFY_EXECUTION_CAP` (5) checks run per view and run. A cache hit does not use up the cap.

Results are cached in `mv_snippet_verifications` (`id`, `mv_status_id`, `sql_hash`, `ddl_hash`, `outcome`,
`reason`, `verified_at`; unique on `mv_status_id`, `sql_hash`, `ddl_hash`). `sql_hash` is the SHA-256 of the
unmasked legacy text. `ddl_hash` is the SHA-256 of the view's stored DDL and the rewrite that was checked, so a
view change or a rewriter change makes a new key. A snippet is checked again only when its key has no row. The
cache holds the outcome, the reason and the time, never row values or sample rows. The app creates the table at
bootstrap, and the job creates it too, best effort.

Each top entry carries `verification`: `{outcome, reason, verified_at, cached}`. The Impact page shows:

| Outcome | Badge | Copy button |
|---|---|---|
| `MATCH` | Verified: same results | shown (copies the rewrite) |
| `MISMATCH` | Results differ: do not use, with the reason | hidden |
| `ORIGINAL_FAN_OUT` | Original query double counts; the SQL is labelled corrected query on the metric view | hidden |
| null, `INCONCLUSIVE_*`, `NOT_COMPARABLE_TOO_LARGE`, `ERROR` | Not verified, with the reason | shown |

A check that raises is stored as `ERROR` with a generic reason and an `error_id`; the warehouse text stays in the
job log. An `ERROR` or `INCONCLUSIVE_*` result is cached like any other, so it stays until the legacy text or the
view changes.

**Latency.** p50 and p95 of finished statements, for view reads and for the legacy statements in the same
window. **Estimated time saved** is `(legacy p50 - view p50) * view reads in 30 days`. It is an estimate from
latency, not a measured saving.

**Materialization health.** The planned grains, the configured and recommended refresh schedule (with a drift
flag), the last refresh status and time, the served share of the 5 slowest sampled queries (the share of their plans that a materialization serves, from
`EXPLAIN EXTENDED`), and upkeep cost from `system.billing.usage`, matched on the materialization pipeline ID.

## 8. Identity and authorization

Three identities act, and the app decides which one does each action.

**The app service principal** does shared work: Lakebase state, jobs (`run_now`, `get_run`, `reset`,
`update`, and `create` and `delete` for the discovery pipeline jobs), LLM calls through the gateway (and the serving fallback), metadata reads during generation, all DDL
in the output catalog and schema (`CREATE`, `REFRESH`, `TAG`, `GRANT`, `DROP`), consumer grants, and cost and
billing reads. A pipeline job runs as the job identity, so creating one needs the Service Principal User role on
that identity (INSTALL, step 5). With the role, the app can run any task as the job identity: the two identities
stay apart only on a deployment without the role, which has the Default pipeline only.

**The caller** is identified by the forwarded token (`x-forwarded-access-token`). The app uses the token for
the caller's identity (SCIM Me) and the app's permission list, and for checks that must follow the caller's
privileges: the source access gate before generate and create, and validation queries. Unity Catalog
privileges, row filters and column masks apply to those queries. The token is never logged or stored; the
cache key is its SHA-256. The caller needs `CAN_USE` on the warehouse. The declared scope is `sql`. Identity and
permission reads (`iam.current-user:read`, `iam.access-control:read`) are granted by default; the platform rejects
them when declared. The app makes no Unity Catalog REST call with this token.

The `x-forwarded-*` identity headers (email and token) are trusted only because the Databricks Apps proxy sets them. The app is reached only through that proxy; a deployment that exposes it any other way must not rely on these headers.

**The job run-as identity** (a service principal in production) runs discovery and adoption. It reads query
history with statement text (`databricks_pii_access`), lineage, billing and list prices. It writes the staging
Delta tables and the Lakebase tables, through its Lakebase role (created by the prod bundle): the app owns the
tables and, on every start, grants that role `SELECT`, `INSERT` and `UPDATE` on them and use of their sequences. It reads the metric views and their sources with `EXPLAIN`, `DESCRIBE` and
re-validation `SELECT` (see INSTALL, step 5). Discovery mining excludes the statements issued by every discovery job
of the deployment (`discovery_config.discovery_job_ids`) and by the adoption job, matched by
`query_source.job_info.job_id`. The job identity is excluded by name only when it is
a service principal (a UUID, or a value with no `@`). A human deployer's own queries are mined as the workload.
Adoption applies the same rule to consumer counts. Its job run logs can contain raw statement text, so whoever holds `CAN_VIEW` on the discovery or adoption job sees it: treat that grant as admin-level.

Who may act, enforced in the backend:

| Action | Who |
|---|---|
| Read settings (`GET /config`) | Any user of the app, except infrastructure keys (cluster and warehouse ids, node types, consumer principals): admins only. The identity of the last editor is shown to admins only |
| Change settings (identifier keys are validated), change schedules, start discovery, refresh costs (`POST /cost/refresh`), force a cost or impact rebuild, force finalize, read node types and clusters | Admins: workspace admins, or identities with `CAN_MANAGE` on the app |
| Start an adoption refresh (Impact page) | Any user of the app, at most once per 10 minutes (HTTP 429 during the cooldown) |
| Generate | Source access gate for the caller; for a group, its last generator or an admin |
| Create | Owner or admin, and the source access gate on the stored and edited sources. An owner's create must match the approved structure (see Who can edit what); a row with no `approved_ddl` needs an admin or regeneration |
| Validate, finalize, roll back | Owner (the user who generated the view) or admin. Rolling back a finalized view is admin only (409 for an owner) |
| Change the refresh schedule | Admin only; the rewritten DDL passes the strict checks and the refresh cap |
| Change DDL | Owner: the edit is applied to the stored DDL. Only agent metadata and removals of unreferenced fields and measures are taken from the submitted body; any expression in it (a masked `?` or changed SQL) is ignored, and any other structural change is 403. Admin: any structure. Every edit passes the strict checks. A finalized view's DDL: admin only |
| Cost and impact rebuilds that run as the app service principal | Any user, at most once per cache TTL (a rebuild that started within the TTL blocks further enqueues); admins are not throttled. Non-admins may read the cost overview and `GET /cost` for the default 30-day period only (other periods are 403) |
| Per-view cost and usage figures (`GET /cost/{id}`, adoption counts per view) | Names, costs and counts for every user, by design. No SQL, no reader identities and no literal values are in these figures |
| LLM group naming (`GET /metric-views`, group detail) | Runs in the background for any caller. At most one naming per group is in flight at a time (reserved when queued), and a failed group cools down for 10 minutes |
| See example SQL and diagnostics | Everyone sees mined SQL with literal values masked (strings, numbers, hex and binary literals, double-quoted strings). Warehouse host, warehouse id and statement text are admin only |
| Adoption SQL (`top_legacy`) | Literal-masked for everyone. Stored rows can still hold raw text; non-admins see it masked, and admins see it as stored |
| Validation reasons and error text | The live caller of a validation sees the structural reason (counts and column names) and the outcome, but no sample rows: sample rows are admin only. Stored and other views get the generic reason and an `error_id` for failures; a stored reason without an `error_id` (such as a structural mismatch) shows the generic failure text. Admins read the warehouse detail in the app logs under that id. Discovery run errors are stored the same way, and the adoption summary's `reason` texts are generic for non-admins |
| Consumption profiles (`consumption_profile` on candidates and groups) | Read counts, hour histograms and the periodic cadence (kind, interval, typical hour) for everyone. Consumer hashes, and the job, dashboard and notebook ids of periodic sources, are admin only |
| View names and rollback | Refused for everyone, admins included, when another live row or an untracked object holds the name. Rollback drops only the object the row created, and never another row's object |
| Other users' identities | Admins only. Other users see `is_owner` |
| View detail (`GET /mv/{id}`, `GET /mv/list`): DDL, approved structure, field map | DDL and field map: owner or admin, and literal-masked for everyone except admins (expressions, joins, filters and window blocks, and the field map's expressions). Other users get blank values. The planner's eligibility reason is admin only; validation reasons and error text are generic for non-admins |
| Adoption reader figures | Counts only, for everyone. No reader identities are stored or returned (no `user_keys`). The fleet figure is the number of distinct readers across the views in the window |
| Activity feed (`GET /dashboard`) | Admins see the stored messages. Other users see the event type and the object name |
| Pipeline runs (`GET /pipeline/runs`) | Anyone reads the stored state. Repairing a run's status and writing its terminal state are admin actions |
| Group metric view YAML | Admins only |
| View DDL | Owner or admin; literal-masked for non-admins |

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
built-in allowlist (reason `UDF_OR_UNSUPPORTED_FUNCTION_NOT_ALLOWED`), so generated views never call one. The
approved structure (`mv_status.approved_ddl`) is the generated definition, and it moves only when an admin writes
the DDL or the schedule. The owner's create is checked against it before any SP statement runs.

Admin check: membership of the `admins` group, or `CAN_MANAGE` on the app in its permission list. An
unreadable permission list counts as not admin (fail closed). The admin decision is cached per token hash for
300 seconds, 5 minutes (`ADMIN_CACHE_TTL_SEC` in `app/backend/auth.py`), so a change of group or app permission can take up
to 5 minutes to apply.

Consumers of a metric view need `SELECT` on the view. The app grants it to the creator and to each principal in
`consumer_principals`. The view reads its sources with its owner's privileges (the app service principal), so
consumers do not need source access to query the view.

That is the governance rule for consumer access. A consumer's grant exposes every source row the view reveals,
not only the rows the consumer could read directly. `consumer_principals` is therefore admin only in Settings,
with help text that says so. Settings warns when the list includes a broad group (`account users` or `users`,
case-insensitive). The warning is in the `warnings` list of the `PUT /api/config` response, and the page shows
the same text. It never blocks a save, and the finalize response does not carry it yet.

## 9. Limitations

- An aggregate computed in a CTE is mined when the outer SELECT passes it through. Re-aggregation is limited to
  the rule in section 3.4.
- Discovery mines GROUP BY dimensions from the outer SELECT only. For a top-N passthrough, the grouping of the inner
  SELECT is not in the view, so such a query is `NOT_COVERED` on a view built from it alone, until mining covers the
  client-visible grain of the wrapper.
- Filters that use an `IN` subquery are not converted into metric view filters.
- A ratio built from scalar subqueries is not a composed measure. Composed measures accept only aggregates.
- A `GROUP BY` expression dimension is named by its SQL alias when the query gives one, else `<column>_<unit>`
  for a truncation, else from its SQL. The rewriter maps a query's GROUP BY and WHERE expressions onto it. GROUP BY
  ordinals, aliases and `GROUP BY ALL` are resolved before mapping.
- The rewriter does not rewrite: `QUALIFY`, `DISTINCT`, windows, `ROLLUP`, `CUBE` or `GROUPING SETS`,
  a CTE or derived table that is an aggregate, a LIMIT or a join (sqlglot does not merge it), a join without an
  `ON` key or with a condition other than key equalities, a self-join, a `SELECT *` wrapper whose columns are not
  in the catalog, a filter on a column that is not a plain dimension, and a subquery in WHERE or HAVING.
  Normalization turns a join USING into ON keys first.
- The rewriter does not check the join kind (INNER or LEFT) of the original against the view, which always keeps
  unmatched source rows. Validation catches a difference as a mismatch, and the INNER hint explains it.
- Views with no stored scope have their examples rewritten with the scope not checked.
- One-to-many joins need DBR 18.1 or later. On older warehouses their measures are left out of the view and
  reported; one_to_many dimensions are never generated.
- A one_to_many join must not sit under a many_to_one join (or the other way round): such hops are removed with
  their fields. Materialization of these views is exact-match only.
- A measure whose aggregation reads columns from two tables is refused, and so is a measure on a lookup that
  is not MIN, MAX or COUNT(DISTINCT). Those fields are not in the view; the generation warnings list them.
- Materialization of a composed measure relies on its components having a shared grain.
- Self-joins are refused by generation until alias-level join trees are supported.
- `UNION` and `UNION ALL` statements are not turned into candidates.
- Foreign tables are not sources. A view is expanded only when `DESCRIBE TABLE EXTENDED ... AS JSON` is available on
  the warehouse; a view nested deeper than 8 levels, that reads a table-valued function or whose definition cannot be
  read is validated by running the pair twice.
- A view is opaque to mining: queries on a view and on the tables behind it become separate candidates, and a fan
  trap inside the view's own joins is reproduced, not detected (the original query double counts the same way).
  The grain rules cover only the joins the metric view declares.
- All discovery pipelines write to the same output and staging schemas: a pipeline narrows what is mined, not
  where the views are created. A deployment whose jobs run as a user (target dev) has the Default pipeline only.
- Savings estimates from latency and from query counts are estimates, not measured savings.
- Accepted residual: rollback drops by name. If another principal replaced the object under the same name after
  this row created it, rollback drops that object too.
- Accepted residual: the live preview cap (10 per candidate or group, 25 per user) is a read followed by an insert,
  with no lock, so concurrent requests can overshoot it; each user's concurrent requests are capped at 2, so the overshoot is at most 2.
