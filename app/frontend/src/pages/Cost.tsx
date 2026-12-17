import { useIsAdmin } from "../api/useIsAdmin";
import { useState } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import {
  DollarSign,
  Sparkles,
  RefreshCw,
  Loader2,
  AlertCircle,
  Search,
  Hammer,
  Repeat,
  Info,
} from "lucide-react";
import {
  fetchCostOverview,
  refreshCostData,
  type CostOverviewResponse,
} from "@/api/client";
import { formatNumber } from "@/lib/utils";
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

function formatUsd(val: number | null | undefined): string {
  if (val == null) return "-";
  if (Math.abs(val) < 0.01) return "$0.00";
  return `$${val.toFixed(2)}`;
}

function formatHealth(status: string | null | undefined): string {
  switch ((status || "").toUpperCase()) {
    case "ACTIVE":
      return "In use";
    case "AT_RISK_UNUSED":
      return "Needs attention";
    case "UNUSED":
      return "Not used";
    case "REGRESSED":
      return "Needs review";
    default:
      return "Unknown";
  }
}

export default function Cost() {
  const [showAdvanced, setShowAdvanced] = useState(false);
  const queryClient = useQueryClient();
  const { data, isLoading, isFetching, error } = useQuery<CostOverviewResponse>({
    queryKey: ["cost-overview"],
    queryFn: () => fetchCostOverview(30),
    refetchInterval: (query) => {
      const current = query.state.data;
      return current?.meta?.refreshing ? 3000 : false;
    },
  });

  const { isAdmin } = useIsAdmin();
  const refreshMutation = useMutation({
    mutationFn: refreshCostData,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ["cost-overview"] });
      queryClient.invalidateQueries({ queryKey: ["cost-summary"] });
      queryClient.invalidateQueries({ queryKey: ["mv-impact"] });
    },
  });
  const meta = data?.meta;

  if (isLoading) {
    return (
      <div className="p-8 flex items-center justify-center h-96 text-muted-foreground">
        <Loader2 size={24} className="animate-spin mr-3" />
        Loading spend and value details...
      </div>
    );
  }

  if (error && !data) {
    return (
      <div className="p-8">
        <div className="bg-destructive/10 border border-destructive/20 rounded-lg p-4 flex items-start gap-3">
          <AlertCircle size={20} className="text-destructive mt-0.5 shrink-0" />
          <div>
            <p className="font-medium text-destructive">Failed to load spend data</p>
            <p className="text-sm text-destructive/90 mt-1">{(error as Error).message}</p>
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
                {meta?.refreshing ? "Preparing spend and value data" : "Spend data is not available yet"}
              </p>
              <p className="text-sm text-muted-foreground mt-1">
                {meta?.last_error
                  ? meta.last_error
                  : "The app is querying billing and query history in the background. This page will update automatically once the cached snapshot is ready."}
              </p>
            </div>
            <div className="flex items-center gap-2">
              <Button
                variant="outline"
                onClick={() => refreshMutation.mutate()}
                disabled={!isAdmin || refreshMutation.isPending || meta?.refreshing}
              >
                {refreshMutation.isPending || meta?.refreshing ? (
                  <Loader2 size={16} className="animate-spin" />
                ) : (
                  <RefreshCw size={16} />
                )}
                {meta?.refreshing ? "Refreshing..." : "Retry refresh"}
              </Button>
            </div>
          </div>
        </div>
      </div>
    );
  }

  const summary = data?.summary;
  const categories = data?.categories;
  const details = data?.details;
  const hasDetails = Boolean(
    details &&
      ((details.recent_discovery_runs?.length ?? 0) > 0 ||
        (details.recent_build_events?.length ?? 0) > 0 ||
        (details.current_upkeep?.length ?? 0) > 0)
  );

  return (
    <div className="p-6 lg:p-8">
      <div className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-foreground">Spend & Value</h1>
          <p className="text-sm text-muted-foreground mt-1">
            Estimated spend to find opportunities, build views, and keep them current over the last {summary?.period_days ?? 30} days
          </p>
          <p className="text-xs text-muted-foreground mt-1">
            {meta?.cached_at
              ? `Cached in Lakebase. Last refreshed ${new Date(meta.cached_at).toLocaleString()}.`
              : "Cached in Lakebase after the first load. Use Update spend to recompute from source."}
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="outline" onClick={() => setShowAdvanced((v) => !v)}>
            <Info size={16} />
            {showAdvanced ? "Hide details" : "Show details"}
          </Button>
          <Button
            variant="outline"
            onClick={() => refreshMutation.mutate()}
            disabled={!isAdmin || refreshMutation.isPending || meta?.refreshing}
          >
            {refreshMutation.isPending || meta?.refreshing ? (
              <Loader2 size={16} className="animate-spin" />
            ) : (
              <RefreshCw size={16} />
            )}
            {meta?.refreshing ? "Refreshing..." : "Update spend"}
          </Button>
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
              {meta?.refreshing ? "Refreshing spend data in background" : "Showing cached spend data"}
            </p>
            <p className="text-sm text-muted-foreground mt-1">
              {meta?.refreshing
                ? "Large billing-table queries are running asynchronously. The cards below stay on the last cached snapshot until the refresh finishes."
                : meta?.last_error}
            </p>
          </div>
        </div>
      )}

      {isFetching && !meta?.refreshing && (
        <p className="text-xs text-muted-foreground mb-4">Checking for newer spend data...</p>
      )}

      <div className="grid grid-cols-1 md:grid-cols-3 gap-4 mb-6">
        <Card>
          <CardContent className="p-4">
            <div className="flex items-center gap-2 text-muted-foreground text-xs mb-1">
              <DollarSign size={14} /> Total Spend
            </div>
            <div className="text-2xl font-bold text-foreground">
              {formatUsd(summary?.total_spend_usd)}
            </div>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="p-4">
            <div className="flex items-center gap-2 text-muted-foreground text-xs mb-1">
              <Sparkles size={14} /> Estimated Value
            </div>
            <div className="text-2xl font-bold text-foreground">
              {formatUsd(summary?.total_estimated_value_usd)}
            </div>
          </CardContent>
        </Card>
        <Card>
          <CardContent className="p-4">
            <div className="flex items-center gap-2 text-muted-foreground text-xs mb-1">
              <Sparkles size={14} /> Net Value
            </div>
            <div className={`text-2xl font-bold ${(summary?.net_value_usd ?? 0) >= 0 ? "text-green-600" : "text-destructive"}`}>
              {formatUsd(summary?.net_value_usd)}
            </div>
          </CardContent>
        </Card>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-3 gap-4 mb-6">
        <Card>
          <CardContent className="p-5">
            <div className="flex items-center gap-2 text-muted-foreground text-xs mb-2">
              <Search size={14} /> {categories?.find_opportunities.label}
            </div>
            <div className="text-2xl font-bold text-foreground">
              {formatUsd(categories?.find_opportunities.cost_usd)}
            </div>
            <p className="text-xs text-muted-foreground mt-2">
              {formatNumber(categories?.find_opportunities.secondary_value ?? 0)} {(categories?.find_opportunities.secondary_label ?? "Discovery runs").toLowerCase()}
            </p>
            {showAdvanced && (
              <div className="text-xs text-muted-foreground mt-1 space-y-1">
                <p>Advanced usage: {formatNumber(categories?.find_opportunities.advanced_dbus ?? 0)}</p>
                <p>AI assistance: {formatUsd(categories?.find_opportunities.breakdown?.ai_assistance_usd)}</p>
                <p>Discovery runs: {formatUsd(categories?.find_opportunities.breakdown?.discovery_runs_usd)}</p>
              </div>
            )}
          </CardContent>
        </Card>
        <Card>
          <CardContent className="p-5">
            <div className="flex items-center gap-2 text-muted-foreground text-xs mb-2">
              <Hammer size={14} /> {categories?.build_views.label}
            </div>
            <div className="text-2xl font-bold text-foreground">
              {formatUsd(categories?.build_views.cost_usd)}
            </div>
            <p className="text-xs text-muted-foreground mt-2">
              {formatNumber(categories?.build_views.secondary_value ?? 0)} {(categories?.build_views.secondary_label ?? "Build steps").toLowerCase()}
            </p>
            {showAdvanced && (
              <div className="text-xs text-muted-foreground mt-1 space-y-1">
                <p>Advanced usage: {formatNumber(categories?.build_views.advanced_dbus ?? 0)}</p>
                <p>AI assistance: {formatUsd(categories?.build_views.breakdown?.ai_assistance_usd)}</p>
                <p>Warehouse work: {formatUsd(categories?.build_views.breakdown?.warehouse_work_usd)}</p>
              </div>
            )}
          </CardContent>
        </Card>
        <Card>
          <CardContent className="p-5">
            <div className="flex items-center gap-2 text-muted-foreground text-xs mb-2">
              <Repeat size={14} /> {categories?.keep_views_current.label}
            </div>
            <div className="text-2xl font-bold text-foreground">
              {formatUsd(categories?.keep_views_current.cost_usd)}
            </div>
            <p className="text-xs text-muted-foreground mt-2">
              {formatNumber(categories?.keep_views_current.secondary_value ?? 0)} {(categories?.keep_views_current.secondary_label ?? "Refreshes").toLowerCase()}
            </p>
            <p className="text-xs text-muted-foreground mt-1">
              Estimated value: {formatUsd(categories?.keep_views_current.value_usd)}
            </p>
            {showAdvanced && (
              <p className="text-xs text-muted-foreground mt-1">
                Advanced usage: {formatNumber(categories?.keep_views_current.advanced_dbus ?? 0)}
              </p>
            )}
          </CardContent>
        </Card>
      </div>

      {!hasDetails && (
        <Card>
          <CardContent className="p-8 text-center text-muted-foreground">
            No spend details available yet.
          </CardContent>
        </Card>
      )}

      <div className="space-y-6">
        <Card>
          <CardContent className="p-0">
            <div className="px-4 py-3 border-b border-border">
              <h2 className="font-semibold text-foreground">Find opportunities</h2>
              <p className="text-sm text-muted-foreground">Recent discovery runs and what they cost.</p>
            </div>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Run</TableHead>
                  <TableHead className="text-right">Queries reviewed</TableHead>
                  <TableHead className="text-right">Patterns found</TableHead>
                  <TableHead className="text-right">Spend</TableHead>
                  {showAdvanced && <TableHead className="text-right">Advanced usage</TableHead>}
                </TableRow>
              </TableHeader>
              <TableBody>
                {(details?.recent_discovery_runs ?? []).map((run) => (
                  <TableRow key={run.run_id}>
                    <TableCell className="font-medium">{run.run_id}</TableCell>
                    <TableCell className="text-right">{formatNumber(run.queries_analyzed)}</TableCell>
                    <TableCell className="text-right">{formatNumber(run.patterns_found)}</TableCell>
                    <TableCell className="text-right">{formatUsd(run.cost_usd)}</TableCell>
                    {showAdvanced && (
                      <TableCell className="text-right">{formatNumber(run.advanced_dbus ?? 0)}</TableCell>
                    )}
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </CardContent>
        </Card>

        <Card>
          <CardContent className="p-0">
            <div className="px-4 py-3 border-b border-border">
              <h2 className="font-semibold text-foreground">Build views</h2>
              <p className="text-sm text-muted-foreground">AI assistance and warehouse work used to build views.</p>
            </div>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>View</TableHead>
                  <TableHead>Build activity</TableHead>
                  <TableHead className="text-right">Spend</TableHead>
                  {showAdvanced && <TableHead className="text-right">Advanced usage</TableHead>}
                </TableRow>
              </TableHeader>
              <TableBody>
                {(details?.recent_build_events ?? []).map((event, idx) => {
                  const latestPhase = (event.latest_phase || event.phase || "").replaceAll("_", " ");
                  const stepCount = event.step_count ?? 1;
                  return (
                    <TableRow key={`${event.mv_name ?? "build"}-${event.mv_status_id ?? idx}`}>
                      <TableCell className="font-medium max-w-[220px] truncate">
                        {event.mv_name?.split(".").pop() || "Discovery naming"}
                      </TableCell>
                      <TableCell className="text-muted-foreground">
                        {stepCount > 1 ? (
                          <div>
                            <div>{formatNumber(stepCount)} steps</div>
                            {latestPhase && (
                              <div className="text-xs text-muted-foreground">
                                Latest: {latestPhase}
                              </div>
                            )}
                          </div>
                        ) : (
                          latestPhase || "-"
                        )}
                      </TableCell>
                      <TableCell className="text-right">{formatUsd(event.cost_usd)}</TableCell>
                      {showAdvanced && (
                        <TableCell className="text-right">
                          {event.advanced_dbus != null
                            ? formatNumber(event.advanced_dbus)
                            : formatNumber(event.total_tokens ?? 0)}
                        </TableCell>
                      )}
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          </CardContent>
        </Card>

        <Card>
          <CardContent className="p-0">
            <div className="px-4 py-3 border-b border-border">
              <h2 className="font-semibold text-foreground">Keep views current</h2>
              <p className="text-sm text-muted-foreground">Ongoing spend to keep finalized views up to date.</p>
            </div>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>View</TableHead>
                  <TableHead className="text-right">Updates</TableHead>
                  <TableHead className="text-right">Spend</TableHead>
                  <TableHead>Health</TableHead>
                  {showAdvanced && <TableHead className="text-right">Advanced usage</TableHead>}
                </TableRow>
              </TableHeader>
              <TableBody>
                {(details?.current_upkeep ?? []).map((row) => (
                  <TableRow key={row.mv_status_id}>
                    <TableCell className="font-medium max-w-[220px] truncate">
                      {row.mv_name.split(".").pop() || row.mv_name}
                    </TableCell>
                    <TableCell className="text-right">{formatNumber(row.refreshes)}</TableCell>
                    <TableCell className="text-right">{formatUsd(row.cost_usd)}</TableCell>
                    <TableCell className="text-muted-foreground">{formatHealth(row.status)}</TableCell>
                    {showAdvanced && (
                      <TableCell className="text-right">{formatNumber(row.advanced_dbus ?? 0)}</TableCell>
                    )}
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      </div>
    </div>
  );
}
