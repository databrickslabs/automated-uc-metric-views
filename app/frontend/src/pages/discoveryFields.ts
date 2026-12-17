// Discovery settings fields and schedule presets, shared by Settings (the defaults) and the pipeline dialog.

export const SCHEDULE_PRESETS: { label: string; cron: string; description: string }[] = [
  { label: "Every hour", cron: "0 0 * * * ?", description: "Runs at the top of every hour" },
  { label: "Every 6 hours", cron: "0 0 */6 * * ?", description: "Runs every 6 hours (00:00, 06:00, 12:00, 18:00 UTC)" },
  { label: "Daily at midnight", cron: "0 0 0 * * ?", description: "Runs once daily at 12:00 AM UTC" },
  { label: "Daily at 8 AM", cron: "0 0 8 * * ?", description: "Runs once daily at 8:00 AM UTC" },
  { label: "Weekly Monday 6 AM", cron: "0 0 6 ? * MON", description: "Runs every Monday at 6:00 AM UTC" },
  { label: "Manual only", cron: "manual", description: "No automatic schedule - trigger from Dashboard" },
];

export function cronToEnglish(cron: string): string {
  if (!cron || cron === "manual") return "No automatic schedule";
  const preset = SCHEDULE_PRESETS.find((p) => p.cron === cron);
  if (preset) return preset.description;

  const parts = cron.split(" ");
  if (parts.length < 6) return `Custom: ${cron}`;

  const [, min, hour, dom, , dow] = parts;

  if (dow !== "?" && dow !== "*") return `Custom: every ${dow} at ${hour}:${min.padStart(2, "0")} UTC`;
  if (dom !== "*" && dom !== "?") return `Custom: day ${dom} at ${hour}:${min.padStart(2, "0")} UTC`;
  if (hour.includes("/")) return `Custom: every ${hour.replace("*/", "")} hours`;
  if (hour !== "*") return `Custom: daily at ${hour}:${min.padStart(2, "0")} UTC`;
  return `Custom: ${cron}`;
}

export type ConfigField = { key: string; label: string; type: "text" | "number" | "date"; hint?: string };

export type ConfigGroup = { title: string; description: string; keys: ConfigField[] };

export const PRIMARY_CONFIG_GROUPS: ConfigGroup[] = [
  {
    title: "Pattern Thresholds",
    description: "Minimum criteria for pattern detection",
    keys: [
      { key: "min_duration_sec", label: "Min Duration (sec)", type: "number" },
      { key: "min_frequency", label: "Min Frequency", type: "number" },
      { key: "min_complexity", label: "Min Complexity", type: "number" },
      { key: "min_daily_compute_waste_sec", label: "Min Daily Compute Waste (sec)", type: "number" },
      { key: "fp_tree_min_support", label: "FP-Tree Min Support", type: "number" },
      { key: "top_patterns_limit", label: "Persisted Top Patterns Limit (0 = all)", type: "number" },
      {
        key: "analysis_start_date",
        label: "Analysis start date",
        type: "date",
        hint: "Inclusive start (UTC calendar day). Query history uses 00:00:00 on this date.",
      },
      {
        key: "analysis_end_date",
        label: "Analysis end date",
        type: "date",
        hint: "Inclusive end (UTC calendar day). Query history uses 23:59:59 on this date.",
      },
    ],
  },
  {
    title: "Target Namespace",
    description: "Where MVs and metric views are created",
    keys: [
      { key: "output_catalog", label: "Catalog", type: "text" },
      { key: "output_schema", label: "Schema", type: "text" },
    ],
  },
  {
    title: "SQL resolution (optional)",
    description:
      "Discovery first filters query history, discovers referenced source objects, then loads column metadata for that observed subset. Default catalog/schema bound object discovery; Skip catalog/schema excludes matching source objects. Set Metadata scope mode to broad to load the whole information_schema scope.",
    keys: [
      {
        key: "default_catalog",
        label: "Default catalog",
        type: "text",
        hint: "e.g. main - empty uses system.information_schema across catalogs; set to scope to one catalog.",
      },
      {
        key: "default_schema",
        label: "Default schema (optional)",
        type: "text",
        hint: "If set, only columns under this schema are loaded; if empty, all non-system schemas (system path: all catalogs).",
      },
      {
        key: "skip_catalog",
        label: "Skip catalog (optional)",
        type: "text",
        hint: "Queries referencing this catalog are excluded from discovery mining when source objects are resolved.",
      },
      {
        key: "skip_schema",
        label: "Skip schema (optional)",
        type: "text",
        hint: "Optional schema pair with Skip catalog. If only Skip schema is set, matching schemas are excluded across catalogs.",
      },
      {
        key: "metadata_scope_mode",
        label: "Metadata scope mode",
        type: "text",
        hint: "observed = load information_schema only for objects referenced by the filtered query subset; broad = full-scope load.",
      },
      {
        key: "metadata_observed_fallback_max",
        label: "Observed metadata fallback max",
        type: "number",
        hint: "If observed object count exceeds this value, fall back to broad metadata loading. 0 disables the size fallback.",
      },
    ],
  },
  {
    title: "LLM Generation Tuning",
    description:
      "MV YAML generation and group naming use deploy-time LLM routing (AI Gateway primary with serving fallback). Endpoint and gateway wiring come from deployment config.",
    keys: [
      { key: "llm_temperature", label: "Temperature", type: "number" },
      { key: "llm_max_tokens", label: "Max Tokens", type: "number" },
      { key: "llm_timeout_sec", label: "Timeout (sec)", type: "number" },
    ],
  },
];

export const ADVANCED_CONFIG_GROUPS: ConfigGroup[] = [
  {
    title: "Discovery job (Databricks)",
    description:
      "Run now sets the compute of the pipeline's job (serverless or a job cluster) through the Jobs API, then starts it. A scheduled run uses the compute its job last ran with.",
    keys: [
      {
        key: "discovery_compute_mode",
        label: "Default compute mode",
        type: "text",
        hint: "serverless, new_cluster, or existing_cluster - used when the Dashboard run does not override compute.",
      },
      {
        key: "discovery_cluster_node_type_id",
        label: "Default node_type_id (new_cluster)",
        type: "text",
        hint: "Databricks node type when mode is new_cluster (e.g. GET /api/pipeline/node-types).",
      },
      {
        key: "discovery_existing_cluster_id",
        label: "Default cluster id (existing_cluster)",
        type: "text",
        hint: "Interactive cluster id when mode is existing_cluster (must be running; GET /api/pipeline/clusters).",
      },
      {
        key: "discovery_num_workers",
        label: "Default workers (new_cluster)",
        type: "number",
        hint: "Worker count for a new job cluster (driver + workers).",
      },
    ],
  },
  {
    title: "UC discovery staging",
    description: "Unity Catalog Delta tables used during discovery (must match app bootstrap)",
    keys: [
      { key: "staging_catalog", label: "Staging catalog", type: "text" },
      { key: "staging_schema", label: "Staging schema", type: "text" },
      { key: "staging_table_filtered", label: "Filtered candidates table", type: "text" },
      { key: "staging_table_parsed", label: "Parsed unique SQL table", type: "text" },
    ],
  },
  {
    title: "Discovery execution (Spark / serverless)",
    description: "Passed to the discovery job; tune if you hit UDF memory or timeouts",
    keys: [
      {
        key: "parse_repartition_count",
        label: "Parse repartition count",
        type: "number",
        hint: "Higher = more shuffle partitions before the Pandas UDF (smaller batches per task).",
      },
      {
        key: "materialize_parsed_delta",
        label: "Materialize parsed Delta (0 or 1)",
        type: "number",
        hint: "Set to 1 on serverless to break lineage after parsing and reduce MEMORY_LIMIT_SERVERLESS risk.",
      },
      {
        key: "max_parse_sql_chars",
        label: "Max SQL chars per query",
        type: "number",
        hint: "Lower values reduce memory in the parser (minimum 1000 in the notebook).",
      },
      {
        key: "driver_chunk_bucket_count",
        label: "Driver chunk buckets",
        type: "number",
        hint: "Partitioning for filtered staging table (pmod of fingerprint hash).",
      },
      {
        key: "mining_parallel_workers",
        label: "Mining parallel workers",
        type: "number",
        hint: "Experimental. 1 builds the trie in one process; values >1 shard by first ranked feature and merge exact sub-tries, with the same result. Benchmark on your workload before enabling broadly.",
      },
      {
        key: "member_lookup_batch",
        label: "Member lookup batch size",
        type: "number",
        hint: "Batch size for downstream driver-side lookups.",
      },
      {
        key: "arrow_max_records_per_batch",
        label: "Arrow max records per batch",
        type: "number",
        hint: "Often ignored on Spark Connect; kept for parity with cluster runs.",
      },
      {
        key: "udf_gc_after_batch",
        label: "UDF GC after batch (0 or 1)",
        type: "number",
        hint: "Set to 1 to run Python gc between UDF batches (minor heap relief).",
      },
    ],
  },
  {
    title: "Adaptive feature support (experimental)",
    description:
      "Optional stability-weighted selection for discovery dimensions and measures. Each pipeline keeps its own copy of these values.",
    keys: [
      {
        key: "feature_support_bootstrap_n",
        label: "Bootstrap iterations",
        type: "number",
        hint: "0 disables adaptive support and keeps the baseline selection exactly. Start with 50 for a lightweight smoke test.",
      },
      {
        key: "feature_support_stability_weight",
        label: "Stability weight",
        type: "number",
        hint: "How strongly bootstrap stability influences borderline G/A feature selection. Current recommended starting point: 0.15.",
      },
      {
        key: "feature_support_adaptive_types",
        label: "Adaptive feature types",
        type: "text",
        hint: "Comma-separated feature kinds to adapt. Default first-slice scope is G,A so joins, predicates, and windows stay on the baseline path.",
      },
    ],
  },
  {
    title: "Advanced (internals)",
    description:
      "Rarely changed. The discovery notebook reads token_schema_version from Lakebase (it is not a job parameter).",
    keys: [
      {
        key: "token_schema_version",
        label: "Token schema version",
        type: "number",
        hint: "Must match discovery code; change only when migrating token formats.",
      },
    ],
  },
];

/** The groups of `groups` restricted to `keys` (a pipeline's own settings), without empty groups. */
export function groupsForKeys(groups: ConfigGroup[], keys: Iterable<string>): ConfigGroup[] {
  const allowed = new Set(keys);
  return groups
    .map((group) => ({ ...group, keys: group.keys.filter((field) => allowed.has(field.key)) }))
    .filter((group) => group.keys.length > 0);
}
