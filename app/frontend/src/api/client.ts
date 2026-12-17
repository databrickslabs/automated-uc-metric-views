/** `/api` at site root, or `<vite-base>/api` when the SPA uses a non-root `base` (e.g. some Databricks Apps URLs). */
export function apiBase(): string {
  const raw = import.meta.env.BASE_URL ?? "/";
  const prefix = raw.replace(/\/+$/, "") || "";
  return prefix ? `${prefix}/api` : "/api";
}

/** True for an absolute http(s) URL. Server-provided links render as anchors only when this holds. */
export function isSafeHttpUrl(url: unknown): url is string {
  return typeof url === "string" && /^https?:\/\//i.test(url);
}

const REQUEST_TIMEOUT_MS = 90_000;
/** Generate/create MV can exceed default API timeout (LLM + warehouse). */
const MV_WORKFLOW_REQUEST_TIMEOUT_MS = 600_000;

function mergeWithTimeout(
  userSignal: AbortSignal | null | undefined,
  timeoutMs: number = REQUEST_TIMEOUT_MS,
): AbortSignal | undefined {
  if (typeof AbortSignal === "undefined" || !("timeout" in AbortSignal)) {
    return userSignal ?? undefined;
  }
  const deadline = AbortSignal.timeout(timeoutMs);
  if (!userSignal) {
    return deadline;
  }
  if ("any" in AbortSignal && typeof AbortSignal.any === "function") {
    return AbortSignal.any([userSignal, deadline]);
  }
  return deadline;
}

/** FastAPI returns `detail` as a string, object, or array of validation errors - coerce to a readable message. */
function stringifyApiErrorDetail(detail: unknown): string {
  if (detail == null || detail === "") return "";
  if (typeof detail === "string") return detail;
  if (Array.isArray(detail)) {
    return detail
      .map((item) => {
        if (item && typeof item === "object" && "msg" in item) {
          const msg = String((item as { msg?: unknown }).msg ?? "");
          const loc = (item as { loc?: unknown[] }).loc;
          const locStr = Array.isArray(loc)
            ? loc.filter((x) => x !== "body" && String(x) !== "body").join(".")
            : "";
          return locStr ? `${locStr}: ${msg}` : msg;
        }
        try {
          return JSON.stringify(item);
        } catch {
          return String(item);
        }
      })
      .filter(Boolean)
      .join("; ");
  }
  if (typeof detail === "object") {
    const obj = detail as {
      message?: unknown;
      diagnostics?: {
        technical?: {
          unknown_source_objects?: unknown;
          non_base_source_objects?: unknown;
          missing_catalog_tables?: unknown;
          source_object_resolution_trace?: Record<string, {
            cache_hit?: boolean;
            cache_table_type?: string | null;
            information_schema_hit?: boolean;
            information_schema_table_type?: string | null;
            fallback_probe_hit?: boolean;
            fallback_probe_table_type?: string | null;
            fallback_probe_error?: string | null;
            final_table_type?: string | null;
          }>;
        };
      };
    };
    if ("message" in obj) {
      const parts: string[] = [];
      const message = stringifyApiErrorDetail(obj.message);
      if (message) parts.push(message);

      const tech = obj.diagnostics?.technical;
      const trace = tech?.source_object_resolution_trace || {};
      const unknown = Array.isArray(tech?.unknown_source_objects)
        ? (tech?.unknown_source_objects as unknown[]).map(String)
        : [];
      const nonBase = Array.isArray(tech?.non_base_source_objects)
        ? (tech?.non_base_source_objects as unknown[]).map(String)
        : [];
      const missing = Array.isArray(tech?.missing_catalog_tables)
        ? (tech?.missing_catalog_tables as unknown[]).map(String)
        : [];

      if (unknown.length > 0) {
        const rendered = unknown.slice(0, 5).map((fqn) => {
          const t = trace[fqn];
          if (!t) return fqn;
          const attempts = [
            t.cache_hit ? `cache=${t.cache_table_type || "hit"}` : "cache=miss",
            t.information_schema_hit ? `is=${t.information_schema_table_type || "hit"}` : "is=miss",
            t.fallback_probe_hit
              ? `probe=${t.fallback_probe_table_type || "hit"}`
              : (t.fallback_probe_error ? "probe=error" : "probe=miss"),
          ];
          if (t.final_table_type) attempts.push(`final=${t.final_table_type}`);
          return `${fqn} [${attempts.join(", ")}]`;
        });
        parts.push(`Unresolved source objects: ${rendered.join("; ")}`);
      }
      if (nonBase.length > 0) {
        parts.push(`Non-base source objects: ${nonBase.slice(0, 5).join(", ")}`);
      }
      if (missing.length > 0) {
        parts.push(`Missing catalog columns: ${missing.slice(0, 5).join(", ")}`);
      }
      return parts.join(" ");
    }
    try {
      return JSON.stringify(detail);
    } catch {
      return String(detail);
    }
  }
  return String(detail);
}

/** Transport-level failure reading an NDJSON stream (e.g. Chrome ERR_HTTP2 behind Databricks Apps proxy). */
function isLikelyNetworkStreamFailure(err: unknown): boolean {
  if (!err) return false;
  const msg = err instanceof Error ? err.message : String(err);
  const lower = msg.toLowerCase();
  const isTypeError = typeof TypeError !== "undefined" && err instanceof TypeError;
  const isDomNetworkError =
    typeof DOMException !== "undefined" &&
    err instanceof DOMException &&
    (err.name === "NetworkError" || err.name === "AbortError");
  return (
    isTypeError ||
    isDomNetworkError ||
    lower.includes("failed to fetch") ||
    lower.includes("network error") ||
    lower.includes("networkerror") ||
    lower.includes("err_http2") ||
    lower.includes("http2_protocol") ||
    lower.includes("fetch failed") ||
    lower.includes("network connection was lost") ||
    lower.includes("load failed") ||
    lower.includes("network request failed") ||
    lower.includes("the user aborted") ||
    msg.includes("ERR_HTTP2")
  );
}

/**
 * True when the first NDJSON streaming attempt should be retried as a non-streaming JSON POST.
 * Includes truncated/parse failures and wrong Content-Type, not only raw network errors.
 */
function isRetriableMvStreamFailure(err: unknown): boolean {
  if (isLikelyNetworkStreamFailure(err)) return true;
  if (err instanceof SyntaxError) return true;
  if (!err) return false;
  const msg = err instanceof Error ? err.message : String(err);
  const lower = msg.toLowerCase();
  return (
    lower.includes("no result received from ndjson stream") ||
    lower.includes("ndjson stream") ||
    lower.includes("network error") ||
    lower.includes("unexpected content-type") ||
    lower.includes("response body is empty") ||
    lower.includes("unexpected token") ||
    lower.includes("json.parse")
  );
}

/**
 * Set to acknowledged once the server's ``init`` event arrives: the mutation was accepted, so a later
 * stream failure must not be retried through the non-stream fallback (that would run it twice).
 */
interface NdjsonAck {
  acknowledged: boolean;
}

async function readNdjsonStream<T>(
  path: string,
  body: object,
  timeoutMs: number,
  ack: NdjsonAck,
): Promise<T> {
  const base = apiBase();
  const url = `${base}${path.startsWith("/") ? path : `/${path}`}`;
  const res = await fetch(url, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Accept: "application/x-ndjson, application/json;q=0.1",
    },
    body: JSON.stringify(body),
    signal: mergeWithTimeout(undefined, timeoutMs),
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: res.statusText }));
    const raw = (err as { detail?: unknown }).detail ?? (err as { message?: unknown }).message;
    throw new Error(stringifyApiErrorDetail(raw) || `HTTP ${res.status}`);
  }
  const ct = (res.headers.get("content-type") || "").toLowerCase();
  if (ct && !ct.includes("ndjson") && !ct.includes("json") && !ct.includes("text/plain")) {
    throw new Error(`Unexpected Content-Type for NDJSON stream: ${ct || "(empty)"}`);
  }
  if (!res.body) {
    throw new Error("Response body is empty (no stream reader)");
  }
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let lastResult: T | null = null;
  let buffer = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const lines = buffer.split("\n");
      buffer = lines.pop() ?? "";
      for (const line of lines) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        let event: {
          type: string;
          result?: T;
          status_code?: number;
          detail?: unknown;
        };
        try {
          event = JSON.parse(trimmed) as typeof event;
        } catch (e) {
          const hint = e instanceof Error ? e.message : String(e);
          throw new SyntaxError(`NDJSON stream parse error: ${hint}`);
        }
        if (event.type === "init") {
          ack.acknowledged = true;
        }
        if (event.type === "error") {
          throw new Error(stringifyApiErrorDetail(event.detail) || "NDJSON stream error");
        }
        if (event.type === "complete" && event.result) {
          lastResult = event.result;
        }
      }
    }
  } finally {
    // Release the connection on every exit, including an error event or a parse error that leaves the
    // server still streaming. Cancelling a finished reader is a no-op.
    reader.cancel().catch(() => undefined);
  }
  if (!lastResult) throw new Error("No result received from NDJSON stream");
  return lastResult;
}

async function request<T>(
  path: string,
  options?: RequestInit & { timeoutMs?: number },
): Promise<T> {
  const base = apiBase();
  const rel = path.startsWith("/") ? path : `/${path}`;
  const url = path.startsWith("http") ? path : `${base}${rel}`;
  const timeoutMs = options?.timeoutMs ?? REQUEST_TIMEOUT_MS;
  // eslint-disable-next-line @typescript-eslint/no-unused-vars
  const { timeoutMs: _omit, ...fetchOpts } = options ?? {};
  const hdrs = fetchOpts.headers;
  const extra =
    hdrs && typeof hdrs === "object" && !(hdrs instanceof Headers)
      ? (hdrs as Record<string, string>)
      : {};
  const res = await fetch(url, {
    ...fetchOpts,
    signal: mergeWithTimeout(fetchOpts.signal ?? undefined, timeoutMs),
    headers: { "Content-Type": "application/json", ...extra },
  });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: res.statusText }));
    const raw = (err as { detail?: unknown; message?: unknown }).detail ?? (err as { message?: unknown }).message;
    const msg = stringifyApiErrorDetail(raw) || `HTTP ${res.status}`;
    throw new Error(msg);
  }
  return res.json();
}

type QueryValue = string | number | boolean | null | undefined;

export interface CachedRefreshMeta {
  cache_key: string;
  period_days: number;
  has_data: boolean;
  refresh_status: string;
  refreshing: boolean;
  stale: boolean;
  cached_at?: string | null;
  last_error?: string | null;
  refresh_started_at?: string | null;
  refresh_finished_at?: string | null;
}

function buildQuery(params?: string | Record<string, QueryValue>): string {
  if (!params) return "";
  if (typeof params === "string") return params ? `?${params}` : "";

  const search = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value === undefined || value === null || value === "") return;
    search.set(key, String(value));
  });
  const query = search.toString();
  return query ? `?${query}` : "";
}

export interface KpiData {
  total_mvs_active: number;
  total_candidates: number;
  active_candidates: number;
  covered_candidates: number;
  stale_candidates: number;
  estimated_monthly_savings_sec: number;
  discovery_pipeline_runs: number;
  avg_query_speedup: number | null;
  validation_pass_rate: number | null;
  total_patterns_found: number;
  last_run_at: string | null;
  unused_mvs: number;
  at_risk_mvs: number;
}

export interface TrendPoint {
  label: string;
  value: number;
}

export interface DashboardData {
  kpis: KpiData;
  activity: Record<string, unknown>[];
  candidates_per_run: TrendPoint[];
  mv_status_breakdown: Record<string, number>;
}

export interface PatternItem {
  id: number;
  pattern_id: string;
  feature_path: unknown;
  full_features: unknown;
  frequency: number;
  avg_duration_sec: number;
  compute_waste_sec: number;
  impact_score: number;
  complexity: number;
  example_sql: string | null;
  created_at: string | null;
  candidate_state: string;
  missed_run_count: number;
  covered_by_mv_status_id: number | null;
  suppression_reason: string | null;
}

export interface PatternsData {
  patterns: PatternItem[];
  trie_json: Record<string, unknown> | null;
  total: number;
}

export interface MVStatusItem {
  id: number;
  candidate_id: number | null;
  group_id: string | null;
  mv_name: string;
  status: string;
  ddl: string;
  generation_type: string;
  error_message: string | null;
  created_at: string | null;
  refreshed_at: string | null;
  validated_at: string | null;
  finalized_at: string | null;
  deprecated_at: string | null;
  created_by: string | null;
  usage_state: string;
  rewrite_probe_status: string | null;
  rewrite_hit_rate: number | null;
}

export interface MVListData {
  items: MVStatusItem[];
  total: number;
}

export interface ConfigItem {
  key: string;
  value: string;
  updated_at: string | null;
  updated_by: string | null;
}

export interface PipelineRun {
  id: number;
  run_id: string;
  started_at: string;
  completed_at: string | null;
  status: string;
  queries_analyzed: number | null;
  patterns_found: number | null;
  elapsed_sec: number | null;
  triggered_by: string | null;
  databricks_run_id: number | null;
  pipeline_id?: number | null;
  pipeline_name?: string | null;
}

export interface PipelineRunResponse {
  run: PipelineRun;
}

// Dashboard
export const fetchDashboard = () => request<DashboardData>("/dashboard");

// Patterns
export const fetchPatterns = (params?: string | Record<string, QueryValue>) =>
  request<PatternsData>(`/patterns${buildQuery(params)}`);

// Metric View Groups
export interface MetricViewGroup {
  id: number;
  run_id: string | null;
  group_id: string;
  group_signature: string | null;
  source_tables: string[];
  join_features: string[];
  dimensions: string[];
  measures: string[];
  member_pattern_ids: string[];
  num_patterns_merged: number;
  total_frequency: number;
  total_impact: number;
  total_compute_waste: number;
  example_sql: string | null;
  metric_view_yaml: string | null;
  status: string;
  created_at: string | null;
  display_name: string | null;
  description: string | null;
  // "fallback" = deterministic name, the app is still naming the group; "llm" or null = named.
  naming_source?: string | null;
  // Component measures of each composed (COMPOSE,compose#hash) measure, keyed by the hash token.
  composed_components?: Record<string, string[]> | null;
  group_state: string;
  covered_by_mv_status_id: number | null;
  suppression_reason: string | null;
  current_mv_status_id: number | null;
  recommended_generation_type?: string;
  generation_reason?: string | null;
}

export interface MetricViewGroupListData {
  groups: MetricViewGroup[];
  total: number;
}

export const fetchMetricViewGroups = (params?: {
  runId?: string;
  pipelineId?: number;
  includeCovered?: boolean;
  limit?: number;
  offset?: number;
}) =>
  request<MetricViewGroupListData>(`/metric-views${buildQuery({
    run_id: params?.runId,
    pipeline_id: params?.pipelineId,
    include_covered: params?.includeCovered,
    limit: params?.limit,
    offset: params?.offset,
  })}`);

export const fetchMetricViewDetail = (groupId: string) =>
  request<MetricViewGroup>(`/metric-views/${groupId}`);

export interface PatternExample {
  pattern_id: string;
  feature_path: string[] | string;
  frequency: number;
  avg_duration_sec: number;
  impact_score: number;
  sql: string;
}

export const fetchMetricViewExamples = (groupId: string, params?: { limit?: number }) =>
  request<{ group_id: string; examples: PatternExample[] }>(
    `/metric-views/${groupId}/examples${buildQuery({ limit: params?.limit })}`
  );

// MV Workflow
export interface GenerateMVOptions {
  candidate_id?: number;
  group_id?: string;
  // Only METRIC_VIEW is accepted by the API; the client sends it on every call.
  generation_type?: "METRIC_VIEW";
}

export interface GenerateMVResponse {
  mv_status_id: number;
  mv_name: string;
  ddl: string;
  generation_type: string;
  generation_reason?: string;
  group_id?: string | null;
  candidate_id?: number | null;
  description?: string;
  uc_tags?: Record<string, string>;
  materialization_plan?: MaterializationPlan | null;
}

async function fetchMvStatusHint(mv_status_id: number): Promise<string> {
  try {
    const detail = await request<{
      mv?: { status?: string; error_message?: string | null };
      error?: string;
    }>(`/mv/${mv_status_id}`, { timeoutMs: 15_000 });
    const status = detail?.mv?.status;
    if (!status) return "";
    const err = detail?.mv?.error_message;
    if (err) {
      const shortErr = String(err).trim().slice(0, 220);
      return ` Backend mv_status=${status}. error_message=${shortErr}`;
    }
    return ` Backend mv_status=${status}.`;
  } catch {
    return "";
  }
}

export const generateMV = (opts: GenerateMVOptions) => {
  const body = { generation_type: "METRIC_VIEW", ...opts };
  return request<GenerateMVResponse>("/mv/generate", {
    method: "POST",
    body: JSON.stringify(body),
    timeoutMs: MV_WORKFLOW_REQUEST_TIMEOUT_MS,
  });
};

/**
 * Create runs as a stream only. A create can start its DDL before the stream fails, so it is never re-sent
 * through the non-stream request. A failure is shown with the row's current status, read back from the server.
 */
export const createMV = async (mv_status_id: number) => {
  const ack: NdjsonAck = { acknowledged: false };
  try {
    return await readNdjsonStream<{ status: string; mv_status_id: number; warnings?: CreateWarning[] }>(
      "/mv/create",
      { mv_status_id, stream: true },
      MV_WORKFLOW_REQUEST_TIMEOUT_MS,
      ack,
    );
  } catch (e) {
    const base = e instanceof Error ? e.message : String(e);
    const statusHint = await fetchMvStatusHint(mv_status_id);
    throw new Error(
      `${base}${statusHint} Check backend create_mv_timing and mv_stream_heartbeat logs for correlation.`
    );
  }
};

export type ValidationOutcome =
  | "MATCH"
  | "MISMATCH"
  | "NOT_COVERED"
  | "NOT_COMPARABLE_TOO_LARGE"
  | "INCONCLUSIVE_DATA_CHANGED"
  | "INCONCLUSIVE_EMPTY"
  | "INCONCLUSIVE"
  | "STALE_MATERIALIZATION"
  | "ORIGINAL_FAN_OUT"
  | "ERROR";

export interface CreateWarning {
  code: string;
  principal: string;
  message: string;
}

export type TotalsOutcome = ValidationOutcome | "NOT_CHECKED";

export interface TotalsVerdict {
  outcome: TotalsOutcome;
  table: string | null;
  reason: string | null;
  // Aggregate values: admins only (non-admin responses carry the verdict and reason).
  baseline?: unknown;
  mv?: unknown;
}

export interface ValidationDetail {
  original_sql: string;
  rewritten_sql: string | null;
  outcome: ValidationOutcome;
  reason: string | null;
  served_by: string | null;
  source_versions?: Record<string, number>;
  baseline_row_count?: number | null;
  mv_row_count?: number | null;
  sample_diff?: Array<{ source?: string; row?: Record<string, unknown>; row_no?: number; column?: string; baseline?: unknown; mv?: unknown }> | null;
  join_hint?: string | null;
  refresh_status?: string | null;
  refresh_time?: string | null;
  scope_reason?: string | null;
  note?: string | null;
  dimensions?: string[];
  measures?: string[];
  pattern_ids?: string[];
}

export type ValidationStatus =
  | "VALIDATED"
  | "PARTIALLY_VALIDATED"
  | "NOT_VALIDATED"
  | "VALIDATION_FAILED";

export interface ValidationSummary {
  outcomes: Record<string, number>;
  queries?: number;
  validated_queries?: number;
  reason?: string | null;
  scope_checked?: boolean;
  scope_derived?: boolean;
  examples_available?: number;
  examples_executed?: number;
  full_compare_used?: boolean;
  validated_measures?: string[];
  unvalidated_measures?: string[];
  validated_dimensions?: string[];
  unvalidated_dimensions?: string[];
  matched_pattern_ids?: string[];
  totals_check?: Record<string, TotalsVerdict>;
  field_coverage?: FieldCoverageEntry[];
}

export interface FieldCoverageEntry {
  name: string;
  kind: "measure" | "dimension";
  proven_by: "example" | "totals" | "components" | null;
  example: number | null; // 1-based position of the example in the validation details
}

export interface ValidationResult {
  status: ValidationStatus | string;
  validation_status?: string;
  mv_status_id: number;
  rewrite_tested: boolean;
  summary?: ValidationSummary;
  message?: string;
  details?: ValidationDetail[];
}

export interface MaterializationPlan {
  eligible: boolean;
  eligibility_reason?: string | null; // omitted for non-admins
  reads_per_day: number;
  schedule: string | null;
  schedule_rule: string | null;
  expected_refreshes_per_day: number;
  rationale: string[];
  grains: Array<{ dimensions: string[]; measures: string[]; covers_pattern_ids?: string[] }>;
  uncovered?: Array<{ pattern_id: string | null; reason: string }>;
  covered_weight_share?: number;
  materialization: { schedule: string; mode: string; materialized_views: Array<Record<string, unknown>> } | null;
  freshness?: Record<string, Record<string, unknown>>;
}

export const validateMV = async (mv_status_id: number, fullCompare = false) => {
  const ack: NdjsonAck = { acknowledged: false };
  const flags = fullCompare ? { full_compare: true } : {};
  try {
    return await readNdjsonStream<ValidationResult>(
      "/mv/validate",
      { mv_status_id, stream: true, ...flags },
      MV_WORKFLOW_REQUEST_TIMEOUT_MS,
      ack,
    );
  } catch (e) {
    if (ack.acknowledged || !isRetriableMvStreamFailure(e)) throw e;
    return request<ValidationResult>("/mv/validate", {
      method: "POST",
      body: JSON.stringify({ mv_status_id, ...flags }),
      timeoutMs: MV_WORKFLOW_REQUEST_TIMEOUT_MS,
    });
  }
};

export interface FinalizeResult {
  status: string;
  mv_status_id: number;
  validation_status: string;
  forced: boolean;
  reason: string | null;
  covered_patterns: boolean;
  covered_pattern_ids?: string[];
  acknowledged_unvalidated_dimensions?: string[];
}

export interface FinalizeOverride {
  force?: boolean;
  reason?: string;
  acknowledge_unvalidated_dimensions?: boolean;
}

export const finalizeMV = (mv_status_id: number, override?: FinalizeOverride) =>
  request<FinalizeResult>("/mv/finalize", {
    method: "POST",
    body: JSON.stringify({ mv_status_id, ...(override ?? {}) }),
  });

export const updateMaterializationSchedule = (mv_status_id: number, schedule: string) =>
  request<{ status: string; schedule: string; expected_refreshes_per_day: number }>(
    `/mv/${mv_status_id}/schedule`,
    { method: "PUT", body: JSON.stringify({ schedule }) },
  );

export const rollbackMV = (mv_status_id: number) =>
  request<{ status: string }>("/mv/rollback", {
    method: "POST",
    body: JSON.stringify({ mv_status_id }),
  });

// Impact monitoring (adoption, migration, performance, materialization, validation)
export type MVUsageState = "ACTIVE" | "NEW" | "AT_RISK_UNUSED" | "UNUSED" | "REGRESSED" | "UNKNOWN";

export interface MVImpactSummary {
  total_mvs: number;
  usage_counts: Record<MVUsageState, number>;
  mv_reads_30d: number;
  distinct_users_30d: number;
  migration_rate: number | null;
  legacy_remaining_30d: number;
  est_time_saved_sec_30d: number | null;
  upkeep_cost_usd_30d: number;
  upkeep_dbus_30d: number;
  validation_pass_rate: number | null;
  cached_at?: string | null;
}

export interface MVAdoptionDay {
  day: string;
  queries: number;
  distinct_users: number;
}

export interface MVConsumerCounts {
  job: number;
  dashboard: number;
  notebook: number;
  sql_query: number;
  genie_space: number;
  alert: number;
  pipeline: number;
  other: number;
}

export interface MVImpactAdoption {
  reads_7d: number;
  reads_30d: number;
  distinct_users_30d: number;
  daily: MVAdoptionDay[];
  consumers: MVConsumerCounts;
}

// Outcome of the job's check that the rewrite returns the same rows as the legacy query. "ORIGINAL_FAN_OUT" is
// not a check: the legacy query double counts, so the rewrite is the corrected query and was never compared.
export interface MVSnippetVerification {
  outcome: string | null;
  reason: string | null;
  verified_at: string | null;
  cached: boolean;
}

export interface MVTopLegacy {
  consumer: string;
  count: number;
  original_sql: string;
  rewritten_sql: string | null;
  rewrite_outcome?: string | null;
  rewrite_reason: string | null;
  // Absent on payloads cached before snippet verification; null for entries with nothing to verify.
  verification?: MVSnippetVerification | null;
}

export interface MVImpactMigration {
  status: "measured" | "partial" | "unknown" | "no_data";
  migration_rate: number | null;
  mv_reads_30d: number;
  legacy_remaining_30d: number;
  legacy_unknown_30d: number;
  top_legacy: MVTopLegacy[];
}

export interface MVImpactPerformance {
  window_days: number;
  mv_p50_ms: number | null;
  mv_p95_ms: number | null;
  legacy_p50_ms: number | null;
  legacy_p95_ms: number | null;
  mv_queries_30d: number;
  est_time_saved_sec_30d: number | null;
}

export interface MVGrain {
  name: string;
  dimensions: string[];
  measures: string[];
}

export interface MVImpactMaterialization {
  grains: MVGrain[];
  grain_count: number;
  schedule: {
    current: string | null;
    recommended: string | null;
    rule: string | null;
    drift: boolean | null;
    rationale: string[];
  };
  last_refresh: {
    status: string | null;
    time: string | null;
    pipeline_id: string | null;
  };
  served_pct: number | null;
  sampled: number;
  upkeep_cost_usd_30d: number | null;
  upkeep_dbus_30d: number | null;
}

export interface MVImpactValidation {
  status: string | null;
  validated_at: string | null;
  outcomes: Record<string, number>;
}

export interface MVImpactDetail {
  mv_status_id: number | null;
  mv_name: string;
  candidate_id: number | null;
  group_id: string | null;
  pattern_id: string | null;
  pattern_ids: string[];
  finalized_at: string | null;
  status: string;
  usage_state: MVUsageState | string;
  last_observed_query_at: string | null;
  evidence_source: string | null;
  adoption: MVImpactAdoption;
  migration: MVImpactMigration;
  performance: MVImpactPerformance;
  materialization: MVImpactMaterialization;
  validation: MVImpactValidation;
}

export interface MVImpactResponse {
  summary: MVImpactSummary;
  details: MVImpactDetail[];
  meta: CachedRefreshMeta;
}

export const fetchMVImpact = () =>
  request<MVImpactResponse>("/mv-impact");

// Adoption job (refresh_mv_adoption notebook)
export interface AdoptionTriggerResponse {
  status: string;
  databricks_run_id: number;
  triggered_at: string;
}

export interface AdoptionStatusResponse {
  configured: boolean;
  state: string | null;
  result_state: string | null;
  databricks_run_id: number | null;
  run_page_url: string | null;
  triggered_at: string | null;
  last_refreshed_at: string | null;
  schedule_cron: string | null;
}

export const refreshAdoption = () =>
  request<AdoptionTriggerResponse>("/adoption/refresh", { method: "POST" });

export const fetchAdoptionStatus = () =>
  request<AdoptionStatusResponse>("/adoption/status");

export const fetchAdoptionSchedule = () =>
  request<{ cron: string }>("/config/adoption-schedule");

export const saveAdoptionSchedule = (cron_expression: string) =>
  request<{ cron: string; status: string }>("/config/adoption-schedule", {
    method: "POST",
    body: JSON.stringify({ cron_expression }),
  });

// Cost tracking
export interface CostCategoryOverview {
  label: string;
  cost_usd: number;
  advanced_dbus?: number | null;
  item_count: number;
  secondary_label: string;
  secondary_value: number;
  value_usd?: number | null;
  breakdown: Record<string, number>;
}

export interface DiscoveryCostDetail {
  run_id: string;
  started_at: string | null;
  completed_at: string | null;
  queries_analyzed: number;
  patterns_found: number;
  cost_usd: number;
  advanced_dbus?: number | null;
}

export interface BuildCostDetail {
  mv_status_id: number | null;
  mv_name: string | null;
  phase: string;
  latest_phase?: string;
  created_at: string | null;
  cost_usd: number;
  advanced_dbus?: number | null;
  query_duration_ms?: number | null;
  task_duration_ms?: number | null;
  step_count?: number;
  prompt_tokens?: number;
  completion_tokens?: number;
  total_tokens?: number;
  backend?: string;
  model?: string;
}

export interface UpkeepCostDetail {
  mv_status_id: number;
  mv_name: string;
  refreshes: number;
  cost_usd: number;
  advanced_dbus?: number | null;
  status: string;
  finalized_at: string | null;
}

export interface CostOverviewResponse {
  summary: {
    period_days: number;
    total_spend_usd: number;
    total_estimated_value_usd: number;
    net_value_usd: number;
    cached_at?: string | null;
  };
  categories: {
    find_opportunities: CostCategoryOverview;
    build_views: CostCategoryOverview;
    keep_views_current: CostCategoryOverview;
  };
  details: {
    recent_discovery_runs: DiscoveryCostDetail[];
    recent_build_events: BuildCostDetail[];
    current_upkeep: UpkeepCostDetail[];
  };
  meta: CachedRefreshMeta;
}

export const fetchCostOverview = (days?: number) =>
  request<CostOverviewResponse>(`/cost/overview${days ? `?days=${days}` : ""}`);

export const refreshCostData = () =>
  request<{
    queued: boolean;
    refreshing: boolean;
    has_data: boolean;
    stale: boolean;
    cached_at?: string | null;
    last_error?: string | null;
  }>("/cost/refresh", { method: "POST" });

export const updateDDL = (mv_status_id: number, ddl: string) =>
  request<{ status: string }>(`/mv/${mv_status_id}/ddl`, {
    method: "PUT",
    body: JSON.stringify({ ddl }),
  });

// Management
export const fetchMVList = (params?: string) =>
  request<MVListData>(`/mv/list${params ? `?${params}` : ""}`);

export const fetchMVDetail = (id: number) =>
  request<Record<string, unknown>>(`/mv/${id}`);

// Settings
export const fetchConfig = () =>
  request<{ items: ConfigItem[] }>("/config");

// warnings: saved-but-flagged concerns (a broad consumer group). A save is never blocked by them.
export const updateConfig = (items: ConfigItem[]) =>
  request<{ items: ConfigItem[]; warnings?: string[] }>("/config", {
    method: "PUT",
    body: JSON.stringify({ items }),
  });

// Discovery pipelines: each has a snapshot of the discovery settings, a schedule and its own job.
export interface DiscoveryPipelineRun {
  run_id: string;
  status: string;
  started_at: string;
  completed_at: string | null;
}

export interface DiscoveryPipeline {
  id: number;
  name: string;
  is_default: boolean;
  status: "PROVISIONING" | "READY" | "ERROR";
  error: string | null;
  job_id: number | null;
  settings: Record<string, string>;
  schedule_cron: string;
  paused: boolean;
  last_run: DiscoveryPipelineRun | null;
}

export interface DiscoveryPipelineList {
  pipelines: DiscoveryPipeline[];
  /** Why new pipelines cannot be created (the discovery job runs as a user), for admins. */
  create_blocked_reason: string | null;
  setting_keys: string[];
}

export interface DiscoveryPipelineInput {
  name?: string;
  settings?: Record<string, string>;
  schedule_cron?: string;
  paused?: boolean;
}

export interface DiscoveryPipelineDiff {
  pipeline_id: number;
  changed: { key: string; settings: string; pipeline: string }[];
}

export const fetchDiscoveryPipelines = () => request<DiscoveryPipelineList>("/pipelines");

export const createDiscoveryPipeline = (body: DiscoveryPipelineInput & { name: string }) =>
  request<DiscoveryPipeline>("/pipelines", { method: "POST", body: JSON.stringify(body), timeoutMs: 180_000 });

export const updateDiscoveryPipeline = (id: number, body: DiscoveryPipelineInput) =>
  request<DiscoveryPipeline>(`/pipelines/${id}`, { method: "PUT", body: JSON.stringify(body), timeoutMs: 180_000 });

export const pauseDiscoveryPipeline = (id: number, paused: boolean) =>
  request<DiscoveryPipeline>(`/pipelines/${id}/pause`, { method: "POST", body: JSON.stringify({ paused }) });

export const deleteDiscoveryPipeline = (id: number) =>
  request<{ deleted: number }>(`/pipelines/${id}`, { method: "DELETE", timeoutMs: 600_000 });

export const fetchDiscoveryPipelineDiff = (id: number) => request<DiscoveryPipelineDiff>(`/pipelines/${id}/diff`);

// Pipeline
export interface PipelineNodeType {
  node_type_id: string;
  instance_type_id: string;
  category: string;
  memory_gb: number;
  cpus: number;
  gpus: number;
  description: string;
  display_order: number;
  label: string;
}

export interface PipelineNodeTypesResponse {
  node_types: PipelineNodeType[];
  categories: Record<string, PipelineNodeType[]>;
  count: number;
  source: string;
  warning?: string;
  failures?: string[];
}

export const fetchPipelineNodeTypes = () =>
  request<PipelineNodeTypesResponse>("/pipeline/node-types");

export interface PipelineClusterRow {
  cluster_id: string;
  cluster_name: string;
  state: string;
  spark_version: string;
  num_workers: number;
}

export interface PipelineClustersResponse {
  clusters: PipelineClusterRow[];
  count: number;
  source: string;
  /** True if results were truncated (see DISCOVERY_LIST_CLUSTERS_MAX on backend). */
  capped?: boolean;
  filter?: string;
  warning?: string;
  failures?: string[];
}

export const fetchPipelineClusters = () =>
  request<PipelineClustersResponse>("/pipeline/clusters");

export interface TriggerPipelineBody {
  /** Preferred: serverless | new_cluster | existing_cluster. cluster_type alone is also accepted. */
  compute_mode?: "serverless" | "new_cluster" | "existing_cluster";
  cluster_type?: string;
  existing_cluster_id?: string;
  num_workers?: number;
  /** Discovery pipeline to run; the Default pipeline when omitted. */
  pipeline_id?: number;
}

export const triggerPipeline = (body?: TriggerPipelineBody) =>
  request<PipelineRunResponse>("/pipeline/run", {
    method: "POST",
    body: JSON.stringify(body ?? {}),
  });

export const fetchPipelineRuns = () =>
  request<{ runs: PipelineRun[] }>("/pipeline/runs");

export interface PipelineStep {
  id: number;
  run_id: string;
  step_key: string;
  label: string;
  status: string;
  detail: string | null;
  started_at: string | null;
  completed_at: string | null;
}

export interface PipelineRunSummary {
  run_id: string;
  status: string;
  queries_analyzed: number | null;
  patterns_found: number | null;
  elapsed_sec: number | null;
  databricks_run_id: number | null;
  pipeline_name?: string | null;
}

export const fetchPipelineSteps = (runId: string) =>
  request<{ steps: PipelineStep[]; run: PipelineRunSummary | null; run_page_url: string | null }>(
    `/pipeline/${runId}/steps`
  );

export interface MeResponse {
  user_name: string;
  is_admin: boolean;
  identified: boolean;
}

export const fetchMe = () => request<MeResponse>("/me");
