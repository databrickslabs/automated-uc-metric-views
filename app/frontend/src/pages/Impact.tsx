import { Fragment, useEffect, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useNavigate } from "react-router-dom";
import {
  TrendingUp,
  Users,
  Zap,
  Clock,
  Loader2,
  AlertCircle,
  RefreshCw,
  ChevronDown,
  ChevronRight,
  Copy,
  Check,
  DollarSign,
  ArrowRightLeft,
} from "lucide-react";
import {
  fetchAdoptionStatus,
  fetchMVImpact,
  isSafeHttpUrl,
  refreshAdoption,
  type MVImpactDetail,
  type MVImpactResponse,
  type MVTopLegacy,
} from "@/api/client";
import { formatNumber } from "@/lib/utils";
import { Badge } from "@/components/ui/badge";
import { Card, CardContent } from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import StatusBadge from "@/components/StatusBadge";

const TERMINAL_RUN_STATES = new Set(["TERMINATED", "INTERNAL_ERROR", "SKIPPED"]);

function formatMs(ms: number | null | undefined): string {
  if (ms == null) return "-";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function formatEstimatedSeconds(sec: number | null | undefined): string {
  if (sec == null) return "-";
  if (sec < 60) return `${Math.round(sec)}s`;
  if (sec < 3600) return `${(sec / 60).toFixed(1)} min`;
  return `${(sec / 3600).toFixed(1)} hours`;
}

function formatPercent(fraction: number | null | undefined): string {
  if (fraction == null) return "-";
  return `${Math.round(fraction * 100)}%`;
}

function formatUsd(value: number | null | undefined): string {
  if (value == null) return "-";
  return `$${value.toFixed(2)}`;
}

function formatUsageState(value: string | null | undefined): string {
  switch ((value || "").toUpperCase()) {
    case "ACTIVE":
      return "In use";
    case "NEW":
      return "New";
    case "AT_RISK_UNUSED":
      return "At risk";
    case "UNUSED":
      return "Unused";
    case "REGRESSED":
      return "Needs review";
    default:
      return "Unknown";
  }
}

function usageVariant(value: string | null | undefined): "success" | "warning" | "destructive" | "secondary" {
  switch ((value || "").toUpperCase()) {
    case "ACTIVE":
      return "success";
    case "AT_RISK_UNUSED":
    case "NEW":
      return "warning";
    case "UNUSED":
    case "REGRESSED":
      return "destructive";
    default:
      return "secondary";
  }
}

function evidenceNote(source: string | null): string | null {
  if (!source) return "No usage evidence yet. Lineage has not reported reads for this view.";
  if (source === "query_history_fallback") {
    return "Usage is estimated from query text because lineage was not readable. Counts can be off.";
  }
  return null;
}

function isTerminal(state: string | null | undefined): boolean {
  return !state || TERMINAL_RUN_STATES.has(state.toUpperCase());
}

function CopyButton({ text }: { text: string }) {
  const [copied, setCopied] = useState(false);
  return (
    <button
      type="button"
      onClick={(e) => {
        e.stopPropagation();
        navigator.clipboard?.writeText(text).then(() => {
          setCopied(true);
          setTimeout(() => setCopied(false), 1500);
        });
      }}
      className="inline-flex items-center gap-1 text-xs text-muted-foreground hover:text-foreground"
    >
      {copied ? <Check size={12} /> : <Copy size={12} />}
      {copied ? "Copied" : "Copy"}
    </button>
  );
}

// The legacy query double counts: its rewrite is the corrected query, which is never an equivalent rewrite.
function isOriginalFanOut(item: MVTopLegacy): boolean {
  return item.rewrite_outcome === "ORIGINAL_FAN_OUT" || item.verification?.outcome === "ORIGINAL_FAN_OUT";
}

// Verified only when the job's check returned MATCH. Anything else on a rewrite is "not verified" (with the reason).
function VerificationBadge({ item }: { item: MVTopLegacy }) {
  if (isOriginalFanOut(item)) {
    return <Badge variant="warning">Original query double counts</Badge>;
  }
  if (!item.rewritten_sql) return null;
  const outcome = item.verification?.outcome;
  if (outcome === "MATCH") return <Badge variant="success">Verified: same results</Badge>;
  if (outcome === "MISMATCH") return <Badge variant="destructive">Results differ: do not use</Badge>;
  return <Badge variant="outline">Not verified</Badge>;
}

function VerificationNote({ item }: { item: MVTopLegacy }) {
  if (isOriginalFanOut(item)) {
    return (
      <p className="text-xs text-muted-foreground mt-1">
        Its results differ from the original by design: the legacy query counts each order once per matching
        line item, and this corrected query counts it once. It is not an equivalent rewrite.
      </p>
    );
  }
  if (!item.rewritten_sql) return null;
  const verification = item.verification;
  if (verification?.outcome === "MATCH") {
    return null;
  }
  if (verification?.outcome === "MISMATCH") {
    return verification.reason ? (
      <p className="text-xs text-destructive mt-1">Reason: {verification.reason}</p>
    ) : null;
  }
  return (
    <p className="text-xs text-muted-foreground mt-1">
      {verification?.reason ? `Not verified: ${verification.reason}` : "Not verified: the check has not run for this query yet."}
    </p>
  );
}

function TopLegacyItem({ item }: { item: MVTopLegacy }) {
  const fanOut = isOriginalFanOut(item);
  const mismatch = item.verification?.outcome === "MISMATCH";
  // The copy button never offers a rewrite that differs from the legacy results or is not an equivalent rewrite.
  const showCopy = !fanOut && !mismatch;
  return (
    <div className="rounded-md border border-border p-3 space-y-2">
      <div className="flex items-center justify-between gap-2 text-xs text-muted-foreground">
        <span className="flex flex-wrap items-center gap-2">
          {item.consumer} · {formatNumber(item.count)} reads in 30 days
          <VerificationBadge item={item} />
        </span>
        {showCopy ? <CopyButton text={item.rewritten_sql || item.original_sql} /> : null}
      </div>
      <div>
        <p className="text-xs font-medium text-muted-foreground mb-1">Legacy SQL (base tables)</p>
        <pre className="text-xs font-mono bg-muted/40 rounded p-2 overflow-x-auto whitespace-pre-wrap">
          {item.original_sql}
        </pre>
      </div>
      <div>
        <p className="text-xs font-medium text-muted-foreground mb-1">
          {fanOut ? "Corrected query on the metric view" : "Rewritten to the metric view"}
        </p>
        {item.rewritten_sql ? (
          <pre className="text-xs font-mono bg-muted/40 rounded p-2 overflow-x-auto whitespace-pre-wrap">
            {item.rewritten_sql}
          </pre>
        ) : (
          <p className="text-xs text-muted-foreground">
            Not rewritten{item.rewrite_reason ? `: ${item.rewrite_reason}` : "."}
          </p>
        )}
        <VerificationNote item={item} />
      </div>
    </div>
  );
}

function DailyBars({ days }: { days: { day: string; queries: number }[] }) {
  if (days.length === 0) {
    return <p className="text-xs text-muted-foreground">No reads in the last 30 days.</p>;
  }
  const max = Math.max(...days.map((d) => d.queries), 1);
  return (
    <div className="flex items-end gap-px h-16" aria-label="Queries per day, last 30 days">
      {days.map((d) => (
        <div
          key={d.day}
          title={`${d.day}: ${d.queries} queries`}
          className="flex-1 bg-primary/70 rounded-sm min-h-[2px]"
          style={{ height: `${Math.max(4, (d.queries / max) * 100)}%` }}
        />
      ))}
    </div>
  );
}

function MvDetailPanel({ detail, onOpen }: { detail: MVImpactDetail; onOpen: () => void }) {
  const note = evidenceNote(detail.evidence_source);
  const m = detail.materialization;
  const mig = detail.migration;
  return (
    <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 p-4 bg-muted/20">
      <div className="space-y-4">
        {note && (
          <p className="text-xs text-amber-700 dark:text-amber-400 flex items-start gap-2">
            <AlertCircle size={14} className="mt-0.5 shrink-0" />
            {note}
          </p>
        )}
        <div>
          <p className="text-xs font-medium text-muted-foreground mb-2">Queries per day (30 days)</p>
          <DailyBars days={detail.adoption.daily.map((d) => ({ day: d.day, queries: d.queries }))} />
        </div>
        <div className="text-xs text-muted-foreground space-y-1">
          <p>
            Consumers (30 days): jobs {detail.adoption.consumers.job}, dashboards{" "}
            {detail.adoption.consumers.dashboard}, notebooks {detail.adoption.consumers.notebook}, SQL queries{" "}
            {detail.adoption.consumers.sql_query}, Genie {detail.adoption.consumers.genie_space}, alerts{" "}
            {detail.adoption.consumers.alert}, other {detail.adoption.consumers.other}
          </p>
          <p>
            Last read: {detail.last_observed_query_at ? new Date(detail.last_observed_query_at).toLocaleString() : "never"}
          </p>
        </div>
        <div>
          <p className="text-xs font-medium text-muted-foreground mb-2">Materialization</p>
          {m.grains.length === 0 ? (
            <p className="text-xs text-muted-foreground">No pre-aggregated grains were planned for this view.</p>
          ) : (
            <ul className="text-xs space-y-1">
              {m.grains.map((g) => (
                <li key={g.name} className="font-mono">
                  {g.name}: {g.dimensions.length} dims, {g.measures.length} measures
                </li>
              ))}
            </ul>
          )}
          {m.schedule.rationale.length > 0 && (
            <ul className="mt-2 text-xs text-muted-foreground list-disc pl-4 space-y-1">
              {m.schedule.rationale.map((line, i) => (
                <li key={i}>{line}</li>
              ))}
            </ul>
          )}
          <p className="text-xs text-muted-foreground mt-2">
            Last refresh: {m.last_refresh.status ?? "unknown"}
            {m.last_refresh.time ? ` at ${m.last_refresh.time}` : ""}
          </p>
        </div>
        <Button variant="outline" size="sm" onClick={onOpen}>
          Open in Explorer
        </Button>
      </div>
      <div className="space-y-3">
        <p className="text-xs font-medium text-muted-foreground">
          Legacy consumers still on base tables
          {mig.status === "unknown" && " (query text unavailable, shown as unknown)"}
          {mig.status === "partial" && " (partial: too many distinct legacy statements)"}
          {mig.status === "no_data" && " (no base-table reads in the window)"}
        </p>
        {mig.top_legacy.length === 0 ? (
          <p className="text-xs text-muted-foreground">Nothing coverable is still read from base tables.</p>
        ) : (
          mig.top_legacy.map((item, i) => <TopLegacyItem key={i} item={item} />)
        )}
      </div>
    </div>
  );
}

export default function Impact() {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [expandedId, setExpandedId] = useState<number | null>(null);
  const { data, isLoading, isFetching, error } = useQuery<MVImpactResponse>({
    queryKey: ["mv-impact"],
    queryFn: fetchMVImpact,
    refetchInterval: (query) => {
      const current = query.state.data;
      return current?.meta?.refreshing ? 3000 : false;
    },
  });
  const adoptionStatus = useQuery({
    queryKey: ["adoption-status"],
    queryFn: fetchAdoptionStatus,
    refetchInterval: (query) => {
      const current = query.state.data;
      return current && current.configured && !isTerminal(current.state) ? 3000 : false;
    },
  });
  const adoptionRun = adoptionStatus.data;
  const adoptionRunning = Boolean(adoptionRun?.configured && !isTerminal(adoptionRun?.state));

  const triggerRefresh = useMutation({
    mutationFn: refreshAdoption,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ["adoption-status"] });
    },
  });

  // When a run reaches a terminal state, reload the impact snapshot once.
  const terminalRunId = adoptionRun && isTerminal(adoptionRun.state) ? adoptionRun.databricks_run_id : null;
  useEffect(() => {
    if (terminalRunId != null) {
      queryClient.invalidateQueries({ queryKey: ["mv-impact"] });
    }
  }, [terminalRunId, queryClient]);

  const meta = data?.meta;

  if (isLoading) {
    return (
      <div className="p-8 flex items-center justify-center h-96 text-muted-foreground">
        <Loader2 size={24} className="animate-spin mr-3" />
        Reading adoption and query history...
      </div>
    );
  }

  if (error && !data) {
    return (
      <div className="p-8">
        <div className="bg-destructive/10 border border-destructive/20 rounded-lg p-4 flex items-start gap-3">
          <AlertCircle size={20} className="text-destructive mt-0.5 shrink-0" />
          <div>
            <p className="font-medium text-destructive">Failed to load impact data</p>
            <p className="text-sm text-destructive/90 mt-1">{(error as Error).message}</p>
            <Button
              variant="outline"
              className="mt-3"
              onClick={() => queryClient.invalidateQueries({ queryKey: ["mv-impact"] })}
            >
              <RefreshCw size={16} />
              Retry
            </Button>
          </div>
        </div>
      </div>
    );
  }

  if (!meta?.has_data) {
    return (
      <div className="p-8">
        <div className="border border-border rounded-lg p-6 flex items-start gap-3 bg-card">
          {meta?.refreshing ? (
            <Loader2 size={20} className="animate-spin text-primary mt-0.5 shrink-0" />
          ) : (
            <AlertCircle size={20} className="text-destructive mt-0.5 shrink-0" />
          )}
          <div className="space-y-3">
            <div>
              <p className="font-medium text-foreground">
                {meta?.refreshing ? "Preparing impact data" : "Impact data is not available yet"}
              </p>
              <p className="text-sm text-muted-foreground mt-1">
                {meta?.last_error
                  ? meta.last_error
                  : "The app is reading adoption data in the background. This page will update automatically once the cached snapshot is ready."}
              </p>
            </div>
            <Button
              variant="outline"
              onClick={() => queryClient.invalidateQueries({ queryKey: ["mv-impact"] })}
              disabled={meta?.refreshing}
            >
              {meta?.refreshing ? (
                <Loader2 size={16} className="animate-spin" />
              ) : (
                <RefreshCw size={16} />
              )}
              {meta?.refreshing ? "Refreshing..." : "Retry"}
            </Button>
          </div>
        </div>
      </div>
    );
  }

  const summary = data?.summary;
  const details: MVImpactDetail[] = data?.details ?? [];
  const counts = summary?.usage_counts;

  const navigateToContext = (detail: MVImpactDetail) => {
    if (detail.group_id) {
      navigate("/explorer", { state: { groupId: detail.group_id } });
      return;
    }
    if (detail.pattern_id) {
      navigate("/explorer", { state: { patternId: detail.pattern_id } });
    }
  };

  return (
    <div className="p-6 lg:p-8 max-w-7xl mx-auto">
      <div className="mb-6 flex items-start justify-between gap-4">
        <div>
          <h1 className="text-2xl font-bold text-foreground">View Impact</h1>
          <p className="text-sm text-muted-foreground mt-1">
            Adoption, migration off base tables, latency, materialization and validation for finalized views
          </p>
          <p className="text-xs text-muted-foreground mt-1">
            {meta?.cached_at
              ? `Cached in Lakebase. Last refreshed ${new Date(meta.cached_at).toLocaleString()}.`
              : "Cached in Lakebase after the first background refresh completes."}
            {adoptionRun?.last_refreshed_at
              ? ` Adoption data last refreshed ${new Date(adoptionRun.last_refreshed_at).toLocaleString()}.`
              : ""}
          </p>
        </div>
        <div className="flex flex-col items-end gap-2 shrink-0">
          <Button
            variant="outline"
            onClick={() => triggerRefresh.mutate()}
            disabled={triggerRefresh.isPending || adoptionRunning || adoptionRun?.configured === false}
          >
            {triggerRefresh.isPending || adoptionRunning ? (
              <Loader2 size={16} className="animate-spin" />
            ) : (
              <RefreshCw size={16} />
            )}
            {adoptionRunning ? "Refreshing adoption..." : "Refresh now"}
          </Button>
          {adoptionRun?.configured === false && (
            <p className="text-xs text-muted-foreground">Adoption job is not bound to this app.</p>
          )}
          {triggerRefresh.error && (
            <p className="text-xs text-destructive">{(triggerRefresh.error as Error).message}</p>
          )}
          {isSafeHttpUrl(adoptionRun?.run_page_url) && adoptionRunning && (
            <a
              href={adoptionRun.run_page_url}
              target="_blank"
              rel="noopener noreferrer"
              className="text-xs text-primary hover:underline"
            >
              View adoption run
            </a>
          )}
        </div>
      </div>

      {(meta?.refreshing || meta?.last_error) && (
        <div
          className={`mb-6 rounded-lg border p-4 flex items-start gap-3 ${
            meta?.last_error && !meta?.refreshing
              ? "border-destructive/20 bg-destructive/10"
              : "border-primary/20 bg-primary/5"
          }`}
        >
          {meta?.refreshing ? (
            <Loader2 size={18} className="animate-spin text-primary mt-0.5 shrink-0" />
          ) : (
            <AlertCircle size={18} className="text-destructive mt-0.5 shrink-0" />
          )}
          <div>
            <p className="text-sm font-medium text-foreground">
              {meta?.refreshing ? "Refreshing impact data in background" : "Showing cached impact data"}
            </p>
            <p className="text-sm text-muted-foreground mt-1">
              {meta?.refreshing
                ? "Query-history analysis is running asynchronously. This page will update when the cached snapshot is ready."
                : meta?.last_error}
            </p>
          </div>
        </div>
      )}

      {isFetching && !meta?.refreshing && (
        <p className="text-xs text-muted-foreground mb-4">Checking for newer impact data...</p>
      )}

      {/* Summary KPIs */}
      {summary && counts && (
        <div className="grid grid-cols-2 lg:grid-cols-4 gap-4 mb-8">
          <Card>
            <CardContent className="p-4">
              <div className="flex items-center gap-2 text-muted-foreground text-xs mb-2">
                <Zap size={14} /> Active Views
              </div>
              <div className="text-2xl font-bold text-foreground">
                {counts.ACTIVE}
                <span className="text-sm font-normal text-muted-foreground"> of {summary.total_mvs}</span>
              </div>
              <p className="text-xs text-muted-foreground mt-1">
                New {counts.NEW} · At risk {counts.AT_RISK_UNUSED} · Unused {counts.UNUSED} · Review {counts.REGRESSED}
              </p>
            </CardContent>
          </Card>
          <Card>
            <CardContent className="p-4">
              <div className="flex items-center gap-2 text-muted-foreground text-xs mb-2">
                <TrendingUp size={14} /> Queries on Views (30 days)
              </div>
              <div className="text-2xl font-bold text-foreground">{formatNumber(summary.mv_reads_30d)}</div>
              <p className="text-xs text-muted-foreground mt-1">
                <Users size={12} className="inline mr-1" />
                {summary.distinct_users_30d} distinct users
              </p>
            </CardContent>
          </Card>
          <Card>
            <CardContent className="p-4">
              <div className="flex items-center gap-2 text-muted-foreground text-xs mb-2">
                <ArrowRightLeft size={14} /> Migration Rate
              </div>
              <div className="text-2xl font-bold text-foreground">{formatPercent(summary.migration_rate)}</div>
              <p className="text-xs text-muted-foreground mt-1">
                {formatNumber(summary.legacy_remaining_30d)} coverable legacy queries still on base tables
              </p>
            </CardContent>
          </Card>
          <Card>
            <CardContent className="p-4">
              <div className="flex items-center gap-2 text-muted-foreground text-xs mb-2">
                <Clock size={14} /> Estimated Time Saved (estimate)
              </div>
              <div className="text-2xl font-bold text-primary">
                {formatEstimatedSeconds(summary.est_time_saved_sec_30d)}
              </div>
              <p className="text-xs text-muted-foreground mt-1">
                Latency gap to legacy queries x view queries, last 30 days
              </p>
            </CardContent>
          </Card>
        </div>
      )}

      {summary && (
        <p className="text-xs text-muted-foreground mb-4 flex items-center gap-2">
          <DollarSign size={12} />
          Upkeep spend last 30 days: {formatUsd(summary.upkeep_cost_usd_30d)}
          {summary.validation_pass_rate != null && (
            <>
              <span aria-hidden="true">·</span>
              Validation pass rate {Math.round(summary.validation_pass_rate)}%
            </>
          )}
        </p>
      )}

      {/* Per-MV detail table */}
      {details.length === 0 ? (
        <Card>
          <CardContent className="p-12 text-center">
            <TrendingUp size={40} className="mx-auto mb-3 text-muted-foreground" />
            <p className="text-muted-foreground">No finalized metric views to measure yet.</p>
            <p className="text-sm text-muted-foreground mt-1">
              Create and finalize a metric view from the Explorer, then check back here.
            </p>
          </CardContent>
        </Card>
      ) : (
        <Card>
          <CardContent className="p-0 overflow-x-auto">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead className="w-8" />
                  <TableHead>View</TableHead>
                  <TableHead>Usage</TableHead>
                  <TableHead className="text-right">Queries 30d</TableHead>
                  <TableHead className="text-right">Users</TableHead>
                  <TableHead className="text-right">Migrated</TableHead>
                  <TableHead className="text-right">p50 view / legacy</TableHead>
                  <TableHead>Materialization</TableHead>
                  <TableHead>Validation</TableHead>
                  <TableHead className="text-right">Upkeep</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {details.map((d) => {
                  const key = d.mv_status_id ?? d.mv_name;
                  const expanded = expandedId === d.mv_status_id;
                  const m = d.materialization;
                  const perf = d.performance;
                  return (
                    <Fragment key={key}>
                      <TableRow
                        onClick={() => navigateToContext(d)}
                        className="cursor-pointer"
                        title="Open related pattern/group in Explorer"
                      >
                        <TableCell>
                          <button
                            type="button"
                            aria-label={expanded ? "Collapse details" : "Expand details"}
                            onClick={(e) => {
                              e.stopPropagation();
                              setExpandedId(expanded ? null : d.mv_status_id);
                            }}
                            className="text-muted-foreground hover:text-foreground"
                          >
                            {expanded ? <ChevronDown size={16} /> : <ChevronRight size={16} />}
                          </button>
                        </TableCell>
                        <TableCell>
                          <div className="font-medium text-foreground truncate max-w-[220px]">{d.mv_name}</div>
                          <div className="text-xs text-muted-foreground font-mono truncate max-w-[220px]">
                            {d.pattern_id ?? "-"}
                          </div>
                        </TableCell>
                        <TableCell>
                          <Badge variant={usageVariant(d.usage_state)}>{formatUsageState(d.usage_state)}</Badge>
                        </TableCell>
                        <TableCell className="text-right text-foreground">
                          {formatNumber(d.adoption.reads_30d)}
                        </TableCell>
                        <TableCell className="text-right text-foreground">
                          {d.adoption.distinct_users_30d}
                        </TableCell>
                        <TableCell className="text-right text-foreground">
                          {d.migration.status === "measured"
                            ? formatPercent(d.migration.migration_rate)
                            : d.migration.status === "unknown"
                              ? "unknown"
                              : d.migration.status === "partial"
                                ? "partial"
                                : "-"}
                        </TableCell>
                        <TableCell className="text-right">
                          <span className="text-primary font-medium">{formatMs(perf.mv_p50_ms)}</span>
                          <span className="text-muted-foreground"> / {formatMs(perf.legacy_p50_ms)}</span>
                        </TableCell>
                        <TableCell>
                          <div className="text-xs text-foreground">
                            {m.grain_count} grain{m.grain_count === 1 ? "" : "s"}
                          </div>
                          <div className="text-xs text-muted-foreground flex items-center gap-1">
                            {m.schedule.current ?? "no schedule"}
                            {m.schedule.drift === true && m.schedule.recommended && (
                              <>
                                <span>→</span>
                                <span>{m.schedule.recommended}</span>
                                <Badge variant="warning">drift</Badge>
                              </>
                            )}
                          </div>
                          <div className="text-xs text-muted-foreground">
                            {m.served_pct != null
                              ? `Served share of the 5 slowest sampled queries: ${Math.round(m.served_pct)}% (${m.sampled} sampled)`
                              : "Served share: not sampled"}
                          </div>
                        </TableCell>
                        <TableCell>
                          {d.validation.status ? (
                            <StatusBadge status={d.validation.status} />
                          ) : (
                            <span className="text-muted-foreground text-xs">Not run</span>
                          )}
                        </TableCell>
                        <TableCell className="text-right text-muted-foreground">
                          {formatUsd(m.upkeep_cost_usd_30d)}
                        </TableCell>
                      </TableRow>
                      {expanded && (
                        <TableRow>
                          <TableCell colSpan={10} className="p-0">
                            <MvDetailPanel detail={d} onOpen={() => navigateToContext(d)} />
                          </TableCell>
                        </TableRow>
                      )}
                    </Fragment>
                  );
                })}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      )}
    </div>
  );
}
