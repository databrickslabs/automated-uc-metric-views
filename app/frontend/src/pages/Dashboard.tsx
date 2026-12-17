import { useIsAdmin } from "../api/useIsAdmin";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import {
  BarChart,
  Bar,
  XAxis,
  YAxis,
  CartesianGrid,
  Tooltip,
  ResponsiveContainer,
  PieChart,
  Pie,
  Cell,
} from "recharts";
import {
  Database,
  Search,
  Clock,
  TrendingUp,
  CheckCircle,
  Activity,
  Zap,
  Play,
  AlertCircle,
  Loader2,
  X,
  Cpu,
} from "lucide-react";
import {
  fetchDashboard,
  triggerPipeline,
  fetchPipelineRuns,
  fetchPipelineNodeTypes,
  fetchPipelineClusters,
  fetchConfig,
  fetchDiscoveryPipelines,
  fetchDiscoveryPipelineDiff,
  updateDiscoveryPipeline,
  createDiscoveryPipeline,
  type DiscoveryPipelineDiff,
  type DiscoveryPipelineInput,
  type PipelineRun,
} from "@/api/client";
import PipelineDialog from "@/components/PipelineDialog";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import KpiCard from "@/components/KpiCard";
import StatusBadge from "@/components/StatusBadge";
import { formatDuration, formatNumber } from "@/lib/utils";
import { useState, useEffect, useRef, useMemo } from "react";
import { useNavigate } from "react-router-dom";

const PIE_COLORS = [
  "hsl(var(--chart-1))",
  "hsl(var(--chart-2))",
  "hsl(var(--chart-3))",
  "hsl(var(--chart-4))",
  "hsl(var(--chart-5))",
];

type Toast = { type: "success" | "error" | "info"; message: string };

export default function Dashboard() {
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const { data, isLoading, error } = useQuery({
    queryKey: ["dashboard"],
    queryFn: fetchDashboard,
  });
  const { isAdmin } = useIsAdmin();
  const [running, setRunning] = useState(false);
  const [toast, setToast] = useState<Toast | null>(null);
  const [pipelineId, setPipelineId] = useState<number | null>(null);
  // Settings that differ from the chosen pipeline's copy: the run asks whether to update it or make a new one.
  const [settingsDiff, setSettingsDiff] = useState<DiscoveryPipelineDiff | null>(null);
  const [createOpen, setCreateOpen] = useState(false);
  const [createError, setCreateError] = useState<string | null>(null);
  const [creating, setCreating] = useState(false);
  const [computeMode, setComputeMode] = useState<"serverless" | "new_cluster" | "existing_cluster">(
    "serverless"
  );
  const [selectedNodeType, setSelectedNodeType] = useState("");
  const [existingClusterId, setExistingClusterId] = useState("");
  const [numWorkers, setNumWorkers] = useState(8);

  const { data: nodeTypesData, isError: nodeTypesError } = useQuery({
    queryKey: ["pipeline-node-types"],
    queryFn: fetchPipelineNodeTypes,
    staleTime: 120_000,
  });

  const { data: clustersData, isError: clustersError, isFetching: clustersFetching } = useQuery({
    queryKey: ["pipeline-clusters"],
    queryFn: fetchPipelineClusters,
    enabled: computeMode === "existing_cluster",
    staleTime: 30_000,
    refetchInterval: computeMode === "existing_cluster" ? 15_000 : false,
  });

  const { data: configData } = useQuery({
    queryKey: ["config"],
    queryFn: fetchConfig,
  });

  const { data: runsData } = useQuery({
    queryKey: ["pipeline-runs"],
    queryFn: fetchPipelineRuns,
    refetchInterval: (query) => {
      const data = query.state.data as { runs?: PipelineRun[] } | undefined;
      const latest = data?.runs?.[0];
      return latest?.status === "RUNNING" ? 4000 : false;
    },
  });

  const latestRun: PipelineRun | null = runsData?.runs?.[0] ?? null;

  const { data: pipelinesData } = useQuery({
    queryKey: ["discovery-pipelines"],
    queryFn: fetchDiscoveryPipelines,
  });
  const pipelines = pipelinesData?.pipelines ?? [];
  const selectedPipeline = pipelines.find((p) => p.id === pipelineId) ?? pipelines.find((p) => p.is_default) ?? null;
  const currentSettings = useMemo(() => {
    const keys = new Set(pipelinesData?.setting_keys ?? []);
    const out: Record<string, string> = {};
    for (const item of configData?.items ?? []) if (keys.has(item.key)) out[item.key] = item.value;
    return out;
  }, [configData, pipelinesData]);
  const createInitial = useMemo(
    () => ({ name: "", settings: currentSettings, schedule_cron: "0 0 3 * * ?", paused: true }),
    [currentSettings],
  );

  /** Apply saved discovery defaults once - do not reset the user’s Compute choice on every config refetch. */
  const seededComputeFromConfig = useRef(false);

  useEffect(() => {
    if (!toast) return;
    const timer = setTimeout(() => setToast(null), 8000);
    return () => clearTimeout(timer);
  }, [toast]);

  useEffect(() => {
    if (!configData?.items || seededComputeFromConfig.current) return;
    seededComputeFromConfig.current = true;
    const m = Object.fromEntries(configData.items.map((i) => [i.key, i.value]));
    const modeRaw = (m.discovery_compute_mode || "serverless").toLowerCase();
    if (modeRaw === "classic" || modeRaw === "new_cluster") {
      setComputeMode("new_cluster");
      const nid = String(m.discovery_cluster_node_type_id || "").trim();
      if (nid) setSelectedNodeType(nid);
    } else if (modeRaw === "existing_cluster") {
      setComputeMode("existing_cluster");
      const eid = String(m.discovery_existing_cluster_id || "").trim();
      if (eid) setExistingClusterId(eid);
    } else {
      setComputeMode("serverless");
    }
    const w = parseInt(String(m.discovery_num_workers || "8"), 10);
    if (!Number.isNaN(w) && w >= 1) setNumWorkers(Math.min(256, w));
  }, [configData]);

  const knownClusterIds = useMemo(
    () => new Set((clustersData?.clusters ?? []).map((c) => c.cluster_id)),
    [clustersData?.clusters]
  );

  const startRun = async (targetPipelineId: number | undefined) => {
    setRunning(true);
    setToast(null);
    try {
      if (computeMode === "new_cluster" && !String(selectedNodeType).trim()) {
        setToast({ type: "error", message: "Select a node type for the new job cluster." });
        setRunning(false);
        return;
      }
      if (computeMode === "existing_cluster" && !String(existingClusterId).trim()) {
        setToast({ type: "error", message: "Select a running cluster, or start one in the workspace first." });
        setRunning(false);
        return;
      }
      const nw = Number(numWorkers);
      const result = await triggerPipeline({
        compute_mode: computeMode,
        cluster_type: computeMode === "new_cluster" ? selectedNodeType : undefined,
        existing_cluster_id: computeMode === "existing_cluster" ? existingClusterId : undefined,
        num_workers: computeMode === "new_cluster" ? nw : undefined,
        pipeline_id: targetPipelineId,
      });
      const runId = result.run.run_id;
      navigate(`/pipeline/${runId}`);
    } catch (err) {
      const msg = err instanceof Error ? err.message : "Unknown error triggering pipeline";
      setToast({ type: "error", message: msg });
    } finally {
      setRunning(false);
    }
  };

  const handleRunPipeline = async () => {
    if (!selectedPipeline) {
      await startRun(undefined);
      return;
    }
    try {
      const diff = await fetchDiscoveryPipelineDiff(selectedPipeline.id);
      if (diff.changed.length > 0) {
        setSettingsDiff(diff);
        return;
      }
    } catch {
      // The comparison is advisory: the run goes on with the pipeline's own settings.
    }
    await startRun(selectedPipeline.id);
  };

  const runUpdated = async () => {
    if (!selectedPipeline || !settingsDiff) return;
    const changes = Object.fromEntries(settingsDiff.changed.map((c) => [c.key, c.settings]));
    setSettingsDiff(null);
    try {
      await updateDiscoveryPipeline(selectedPipeline.id, { settings: changes });
      void queryClient.invalidateQueries({ queryKey: ["discovery-pipelines"] });
      await startRun(selectedPipeline.id);
    } catch (err) {
      setToast({ type: "error", message: err instanceof Error ? err.message : "Could not update the pipeline" });
    }
  };

  const createAndRun = async (value: DiscoveryPipelineInput & { name: string }) => {
    setCreating(true);
    setCreateError(null);
    try {
      const created = await createDiscoveryPipeline(value);
      setCreateOpen(false);
      void queryClient.invalidateQueries({ queryKey: ["discovery-pipelines"] });
      setPipelineId(created.id);
      await startRun(created.id);
    } catch (err) {
      setCreateError(err instanceof Error ? err.message : "Could not create the pipeline");
    } finally {
      setCreating(false);
    }
  };

  if (isLoading) return <div className="p-6 lg:p-8 max-w-7xl mx-auto">Loading dashboard...</div>;
  if (error) return <div className="p-6 lg:p-8 max-w-7xl mx-auto">Error: {(error as Error).message}</div>;
  if (!data) return null;

  const { kpis, activity, candidates_per_run, mv_status_breakdown } = data;

  const pieData = Object.entries(mv_status_breakdown).map(([name, value]) => ({
    name,
    value,
  }));

  return (
    <div className="p-6 lg:p-8 max-w-7xl mx-auto">
      {/* Toast notification */}
      {toast && (
        <div
          className={`mb-4 flex items-center gap-3 px-4 py-3 rounded-lg text-sm border ${
            toast.type === "error"
              ? "bg-destructive/10 text-destructive border-destructive/20"
              : toast.type === "success"
                ? "bg-primary/10 text-primary border-primary/20"
                : "bg-muted text-muted-foreground border"
          }`}
        >
          {toast.type === "error" ? (
            <AlertCircle size={16} className="shrink-0" />
          ) : toast.type === "success" ? (
            <CheckCircle size={16} className="shrink-0" />
          ) : (
            <Loader2 size={16} className="shrink-0 animate-spin" />
          )}
          <span className="flex-1">{toast.message}</span>
          <Button variant="ghost" size="icon" onClick={() => setToast(null)} className="shrink-0 h-8 w-8 opacity-60 hover:opacity-100">
            <X size={14} />
          </Button>
        </div>
      )}

      <div className="flex flex-col gap-4 mb-6">
        <div>
          <h1 className="text-2xl font-bold text-foreground">Admin 360 Dashboard</h1>
          <p className="text-sm text-muted-foreground mt-1">
            Real-time overview of query pattern discovery and MV lifecycle
          </p>
        </div>

        <Card className="border-primary/25 shadow-sm">
          <CardHeader className="pb-2">
            <div className="flex items-center gap-2">
              <Cpu className="h-5 w-5 text-primary shrink-0" aria-hidden />
              <CardTitle className="text-lg">Run pattern discovery</CardTitle>
            </div>
            <p className="text-sm text-muted-foreground font-normal">
              Choose <strong className="text-foreground font-medium">serverless</strong>, a{' '}
              <strong className="text-foreground font-medium">new job cluster</strong> (node type + workers), or an{' '}
              <strong className="text-foreground font-medium">existing cluster</strong> that is already running. The app
              sets the compute of the pipeline's job, then starts it. Successful runs keep your compute choice as the default.
            </p>
          </CardHeader>
          <CardContent className="space-y-4">
            <div className="flex flex-col lg:flex-row flex-wrap gap-4 lg:items-end">
              <label className="flex-1 min-w-[min(100%,200px)] block">
                <span className="text-sm font-medium text-foreground">Pipeline</span>
                <select
                  value={selectedPipeline?.id ?? ""}
                  onChange={(e) => setPipelineId(Number(e.target.value))}
                  className="mt-1 block w-full bg-background border rounded-md px-3 py-2 text-sm focus:ring-2 focus:ring-ring outline-none"
                >
                  {pipelines.map((p) => (
                    <option key={p.id} value={p.id} disabled={p.status !== "READY"}>
                      {p.name}
                    </option>
                  ))}
                </select>
              </label>
              <label className="flex-1 min-w-[min(100%,240px)] block">
                <span className="text-sm font-medium text-foreground">Compute</span>
                <span className="sr-only">Serverless, new job cluster, or attach an existing cluster</span>
                <select
                  value={computeMode}
                  onChange={(e) => {
                    const v = e.target.value as typeof computeMode;
                    setComputeMode(v);
                    if (v === "existing_cluster") {
                      void queryClient.invalidateQueries({ queryKey: ["pipeline-clusters"] });
                    }
                  }}
                  className="mt-1.5 block w-full bg-background border border-input rounded-md px-3 py-2.5 text-sm text-foreground focus:ring-2 focus:ring-ring focus:outline-none"
                >
                  <option value="serverless">Serverless</option>
                  <option value="new_cluster">New job cluster (classic)</option>
                  <option value="existing_cluster">Existing cluster (must be running)</option>
                </select>
              </label>
              {computeMode === "new_cluster" ? (
                <>
                  <label className="flex-1 min-w-[min(100%,280px)] block">
                    <span className="text-sm font-medium text-foreground">Node type</span>
                    <select
                      value={selectedNodeType}
                      onChange={(e) => setSelectedNodeType(e.target.value)}
                      className="mt-1.5 block w-full bg-background border border-input rounded-md px-3 py-2.5 text-sm text-foreground focus:ring-2 focus:ring-ring focus:outline-none"
                    >
                      <option value="">Select node type…</option>
                      {Object.entries(nodeTypesData?.categories ?? {}).map(([cat, types]) => (
                        <optgroup key={cat} label={cat}>
                          {types.map((nt) => (
                            <option key={nt.node_type_id} value={nt.node_type_id}>
                              {nt.label}
                            </option>
                          ))}
                        </optgroup>
                      ))}
                    </select>
                  </label>
                  <label className="w-full lg:w-32 block">
                    <span className="text-sm font-medium text-foreground">Workers</span>
                    <input
                      type="number"
                      min={1}
                      max={256}
                      value={numWorkers}
                      onChange={(e) => setNumWorkers(parseInt(e.target.value, 10) || 1)}
                      className="mt-1.5 block w-full bg-background border border-input rounded-md px-3 py-2.5 text-sm text-foreground focus:ring-2 focus:ring-ring focus:outline-none"
                    />
                  </label>
                </>
              ) : null}
              {computeMode === "existing_cluster" ? (
                <div className="flex-1 min-w-[min(100%,360px)] space-y-2">
                  <label className="block">
                    <span className="text-sm font-medium text-foreground">Cluster (RUNNING)</span>
                    <span className="sr-only">Choose a cluster or paste its ID</span>
                    <select
                      disabled={clustersFetching}
                      value={knownClusterIds.has(existingClusterId) ? existingClusterId : ""}
                      onChange={(e) => setExistingClusterId(e.target.value)}
                      className="mt-1.5 block w-full bg-background border border-input rounded-md px-3 py-2.5 text-sm text-foreground focus:ring-2 focus:ring-ring focus:outline-none"
                    >
                      <option value="">{clustersFetching ? "Loading clusters…" : "- Choose a cluster -"}</option>
                      {(clustersData?.clusters ?? []).map((c) => (
                        <option key={c.cluster_id} value={c.cluster_id}>
                          {c.cluster_name} ({c.cluster_id})
                        </option>
                      ))}
                    </select>
                  </label>
                  <label className="block">
                    <span className="text-xs font-medium text-muted-foreground">Cluster ID</span>
                    <input
                      type="text"
                      autoComplete="off"
                      spellCheck={false}
                      value={existingClusterId}
                      onChange={(e) => setExistingClusterId(e.target.value.trim())}
                      placeholder="e.g. 0923-120936-abcdef12 (same value as the list above)"
                      className="mt-1 block w-full bg-background border border-input rounded-md px-3 py-2 text-sm text-foreground focus:ring-2 focus:ring-ring focus:outline-none"
                    />
                  </label>
                  {clustersData?.capped ? (
                    <p className="text-xs text-amber-700 dark:text-amber-500">
                      List truncated ({clustersData.count} shown). Raise DISCOVERY_LIST_CLUSTERS_MAX or paste an ID.
                    </p>
                  ) : null}
                  <p className="text-xs text-muted-foreground">
                    API lists only <strong className="text-foreground font-medium">RUNNING</strong> clusters. If empty,
                    start an interactive cluster in Compute, wait until it is running, then refresh or paste the ID from
                    the cluster URL.
                  </p>
                </div>
              ) : null}
              <Button
                onClick={handleRunPipeline}
                disabled={running || !isAdmin}
                className="shrink-0 lg:self-end h-10 px-6"
                size="default"
              >
                {running ? <Loader2 size={16} className="animate-spin" /> : <Play size={16} />}
                {running ? "Starting…" : "Run Discovery"}
              </Button>
            </div>
            {nodeTypesError ? (
              <p className="text-sm text-destructive">
                Could not load node types from the workspace. Serverless still works; for new job clusters, set defaults under
                Settings → Discovery job (Databricks), or fix Jobs/API permissions for the app SP.
              </p>
            ) : null}
            {clustersError && computeMode === "existing_cluster" ? (
              <p className="text-sm text-destructive">
                Could not list clusters. Ensure the app identity can use the Clusters API, or pick serverless / new cluster
                instead.
              </p>
            ) : null}
            {nodeTypesData?.warning ? (
              <p className="text-sm text-amber-700 dark:text-amber-500">{nodeTypesData.warning}</p>
            ) : null}
            {clustersData?.warning && computeMode === "existing_cluster" ? (
              <p className="text-sm text-amber-700 dark:text-amber-500">{clustersData.warning}</p>
            ) : null}
          </CardContent>
        </Card>
      </div>

      {/* Latest Pipeline Run Status - click to view details */}
      {latestRun && (
        <Card
          onClick={() => navigate(`/pipeline/${latestRun.run_id}`)}
          className={`mb-6 cursor-pointer hover:shadow-md transition-shadow ${
            latestRun.status === "RUNNING"
              ? "bg-primary/10 border-primary/30"
              : latestRun.status === "FAILED"
                ? "bg-destructive/10 border-destructive/30"
                : "border"
          }`}
        >
          <CardContent className="p-4">
            <div className="flex items-center justify-between">
              <div className="flex items-center gap-3">
                {latestRun.status === "RUNNING" && (
                  <Loader2 size={18} className="text-primary animate-spin shrink-0" />
                )}
                <div>
                  <div className="flex items-center gap-2">
                    <span className="text-sm font-semibold text-foreground">Latest Pipeline Run</span>
                    <StatusBadge status={latestRun.status} />
                  </div>
                  <p className="text-xs text-muted-foreground mt-0.5">
                    {latestRun.run_id} &middot; {latestRun.triggered_by ?? "system"} &middot;{" "}
                    {new Date(latestRun.started_at).toLocaleString()}
                  </p>
                </div>
              </div>
              <div className="flex gap-6 text-sm">
                {latestRun.queries_analyzed != null && (
                  <div className="text-center">
                    <p className="font-semibold text-foreground">{formatNumber(latestRun.queries_analyzed)}</p>
                    <p className="text-xs text-muted-foreground">Queries analyzed</p>
                  </div>
                )}
                {latestRun.patterns_found != null && (
                  <div className="text-center">
                    <p className="font-semibold text-foreground">{latestRun.patterns_found}</p>
                    <p className="text-xs text-muted-foreground">Patterns found</p>
                  </div>
                )}
                {latestRun.elapsed_sec != null && (
                  <div className="text-center">
                    <p className="font-semibold text-foreground">{latestRun.elapsed_sec.toFixed(1)}s</p>
                    <p className="text-xs text-muted-foreground">Elapsed</p>
                  </div>
                )}
              </div>
            </div>
          </CardContent>
        </Card>
      )}

      {/* KPI Cards */}
      <div className="grid grid-cols-2 lg:grid-cols-4 gap-4 mb-8">
        <KpiCard
          title="Active MVs"
          value={kpis.total_mvs_active}
          icon={<Database size={20} />}
          subtitle="Read in the last 7 days"
        />
        <KpiCard
          title="Candidates"
          value={formatNumber(kpis.total_candidates)}
          icon={<Search size={20} />}
          subtitle="Patterns discovered"
        />
        <KpiCard
          title="Active Candidates"
          value={formatNumber(kpis.active_candidates)}
          icon={<Activity size={20} />}
          subtitle="Still worth reviewing"
        />
        <KpiCard
          title="Covered"
          value={formatNumber(kpis.covered_candidates)}
          icon={<CheckCircle size={20} />}
          subtitle="Already solved by finalized MV"
        />
        <KpiCard
          title="Stale"
          value={formatNumber(kpis.stale_candidates)}
          icon={<Clock size={20} />}
          subtitle="Not seen in recent runs"
        />
        <KpiCard
          title="Est. Monthly Savings (modeled)"
          value={formatDuration(kpis.estimated_monthly_savings_sec)}
          icon={<TrendingUp size={20} />}
          subtitle="Modeled compute time, not measured"
          trend="up"
        />
        <KpiCard
          title="Validation Pass Rate"
          value={kpis.validation_pass_rate != null ? `${kpis.validation_pass_rate.toFixed(0)}%` : "N/A"}
          icon={<CheckCircle size={20} />}
          subtitle={`${kpis.discovery_pipeline_runs} pipeline runs`}
        />
        <KpiCard
          title="Total Patterns Found"
          value={formatNumber(kpis.total_patterns_found)}
          icon={<Zap size={20} />}
        />
        <KpiCard
          title="Pipeline Runs"
          value={kpis.discovery_pipeline_runs}
          icon={<Activity size={20} />}
        />
        <KpiCard
          title="At-Risk MVs"
          value={kpis.at_risk_mvs}
          icon={<AlertCircle size={20} />}
          subtitle="No reads in 7 days"
        />
        <KpiCard
          title="Unused MVs"
          value={kpis.unused_mvs}
          icon={<Database size={20} />}
          subtitle="No reads in 30 days, finalized over 30 days ago"
        />
        <KpiCard
          title="Last Discovery"
          value={kpis.last_run_at ? new Date(kpis.last_run_at).toLocaleDateString() : "Never"}
          icon={<Clock size={20} />}
        />
      </div>

      {/* Charts Row */}
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6 mb-8">
        {/* Candidates per run */}
        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-sm font-semibold text-foreground">Patterns per Pipeline Run</CardTitle>
          </CardHeader>
          <CardContent>
            {candidates_per_run.length > 0 ? (
              <ResponsiveContainer width="100%" height={240}>
                <BarChart data={candidates_per_run}>
                  <CartesianGrid strokeDasharray="3 3" stroke="hsl(var(--border))" />
                  <XAxis dataKey="label" tick={{ fontSize: 11 }} />
                  <YAxis tick={{ fontSize: 11 }} />
                  <Tooltip />
                  <Bar dataKey="value" fill="hsl(var(--chart-1))" radius={[4, 4, 0, 0]} />
                </BarChart>
              </ResponsiveContainer>
            ) : (
              <EmptyState text="No pipeline runs yet" />
            )}
          </CardContent>
        </Card>

        {/* MV Status Breakdown */}
        <Card>
          <CardHeader className="pb-2">
            <CardTitle className="text-sm font-semibold text-foreground">MV Status Breakdown</CardTitle>
          </CardHeader>
          <CardContent>
            {pieData.length > 0 ? (
              <ResponsiveContainer width="100%" height={240}>
                <PieChart>
                  <Pie
                    data={pieData}
                    cx="50%"
                    cy="50%"
                    innerRadius={50}
                    outerRadius={90}
                    paddingAngle={2}
                    dataKey="value"
                    label={({ name, value }) => `${name}: ${value}`}
                  >
                    {pieData.map((_, i) => (
                      <Cell key={i} fill={PIE_COLORS[i % PIE_COLORS.length]} />
                    ))}
                  </Pie>
                  <Tooltip />
                </PieChart>
              </ResponsiveContainer>
            ) : (
              <EmptyState text="No metric views yet" />
            )}
          </CardContent>
        </Card>
      </div>

      {/* Activity Feed */}
      <Card>
        <CardHeader className="pb-2">
          <CardTitle className="text-sm font-semibold text-foreground">Recent Activity</CardTitle>
        </CardHeader>
        <CardContent>
          {activity.length > 0 ? (
            <div className="divide-y divide-border">
              {activity.map((a: { event_type?: string; message?: string; user_email?: string; created_at?: string }, i: number) => (
                <div key={i} className="py-3 flex items-start gap-3">
                  <div className="mt-0.5">
                    <StatusBadge status={String(a.event_type || "")} />
                  </div>
                  <div className="flex-1 min-w-0">
                    <p className="text-sm text-foreground truncate">{String(a.message)}</p>
                    <p className="text-xs text-muted-foreground mt-0.5">
                      {a.user_email && `${a.user_email} · `}
                      {a.created_at ? new Date(a.created_at).toLocaleString() : ""}
                    </p>
                  </div>
                </div>
              ))}
            </div>
          ) : (
            <EmptyState text="No activity yet. Run a discovery pipeline to get started." />
          )}
        </CardContent>
      </Card>

      <Dialog open={settingsDiff !== null} onOpenChange={(open) => (open ? null : setSettingsDiff(null))}>
        <DialogContent className="max-w-xl">
          <DialogHeader>
            <DialogTitle>Settings differ from {selectedPipeline?.name}</DialogTitle>
            <DialogDescription>
              The pipeline runs with its own copy of the discovery settings. These Settings changed since:
            </DialogDescription>
          </DialogHeader>
          <ul className="text-sm space-y-1">
            {(settingsDiff?.changed ?? []).map((c) => (
              <li key={c.key} className="font-mono">
                {c.key}: {c.pipeline || "(empty)"} → {c.settings || "(empty)"}
              </li>
            ))}
          </ul>
          <DialogFooter>
            <Button
              variant="outline"
              onClick={() => {
                setSettingsDiff(null);
                if (selectedPipeline) void startRun(selectedPipeline.id);
              }}
            >
              Run unchanged
            </Button>
            <Button
              variant="outline"
              disabled={Boolean(pipelinesData?.create_blocked_reason)}
              title={pipelinesData?.create_blocked_reason ?? undefined}
              onClick={() => {
                setSettingsDiff(null);
                setCreateError(null);
                setCreateOpen(true);
              }}
            >
              Create a new pipeline
            </Button>
            <Button onClick={() => void runUpdated()}>Update {selectedPipeline?.name} and run</Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>

      <PipelineDialog
        open={createOpen}
        onOpenChange={setCreateOpen}
        mode="create"
        initial={createInitial}
        settingKeys={pipelinesData?.setting_keys ?? []}
        saving={creating}
        error={createError}
        onSave={(value) => void createAndRun(value)}
      />
    </div>
  );
}

function EmptyState({ text }: { text: string }) {
  return (
    <div className="flex items-center justify-center h-48 text-muted-foreground text-sm">
      {text}
    </div>
  );
}
