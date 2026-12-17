# Version changelog

## 0.1.0

First release.

- **Discovery**: mines `system.query.history` into ranked candidate groups (SPJG features, workload-weighted
  FP-tree, semantic merge). Sources can be base tables, views (including views on views), materialized views,
  streaming tables and system tables.
- **Discovery pipelines**: several discovery scopes, each with its own copy of the settings, its own schedule and its
  own job (the bundle job is the Default pipeline). Each pipeline ages only the candidates it found.
- **Generation**: deterministic metric view YAML (specification 1.1) with join key attribution, join cardinality
  checks, measure grain rules (`one_to_many` joins on DBR 18.1+), expression dimensions and composed ratios. The
  model only writes display names, synonyms and comments.
- **Validation**: every example query is rewritten onto the view with `MEASURE()` and both result sets are compared,
  with a totals check per measure, per-field proofs and a full warehouse comparison for large results. Finalize is
  gated on the proofs.
- **Materialization**: grains and refresh schedule planned from the mined workload and the source change history.
- **Adoption**: a daily job measures reads from `system.access.table_lineage`, usage states, migration rate,
  verified migration snippets and materialization health.
- **Security**: caller-token access gate before any app service principal statement, owner-or-admin workflow
  rules, literal-masked SQL for non-admins, strict DDL guard, and admin-only consumer grants.
- **Packaging**: one Declarative Automation Bundle (Databricks App, discovery and adoption jobs, Lakebase, and in
  prod the job identity's Lakebase role) and a one-command install, `scripts/install.py`, that deploys, starts the
  app, applies the grants and sets the output location.
