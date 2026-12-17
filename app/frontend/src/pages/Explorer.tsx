import { useEffect, useMemo, useState } from "react";
import { useQuery, useMutation } from "@tanstack/react-query";
import { useLocation, useNavigate } from "react-router-dom";
import {
  Database,
  Layers,
  Zap,
  Loader2,
  AlertCircle,
  Clock,
  TrendingUp,
  ChevronDown,
  ChevronRight,
  Code,
} from "lucide-react";
import {
  fetchMetricViewGroups,
  fetchDiscoveryPipelines,
  fetchPatterns,
  fetchMetricViewExamples,
  generateMV,
  type MetricViewGroup,
  type PatternItem,
  type PatternExample,
} from "@/api/client";
import { formatNumber } from "@/lib/utils";
import SqlPreview from "@/components/SqlPreview";
import { Card, CardContent } from "@/components/ui/card";
import { Button } from "@/components/ui/button";
import { Badge } from "@/components/ui/badge";
import { ScrollArea } from "@/components/ui/scroll-area";

const GROUP_PAGE_SIZE = 100;
const PATTERN_PAGE_SIZE = 100;
const EXAMPLE_LIMIT = 25;

function groupDisplayName(g: MetricViewGroup): string {
  if (g.display_name) return g.display_name;
  const tables = g.source_tables ?? [];
  return tables.map((t) => t.split(".").pop() || t).join(" + ") || "Unknown group";
}

// One component of a composed measure, e.g. "SUM,o_totalprice" -> "SUM o_totalprice".
function formatMeasureComponent(m: string): string {
  const [func = "", ...args] = m.split(",");
  const col =
    args
      .filter((p) => p && p !== "default")
      .map((p) => p.replace(/#[0-9a-f]{8}$/, "").replace(/\+/g, " + "))
      .join(", ") || "*";
  return `${func} ${col}`;
}

// Readable label for a group measure key. Composed measures are keyed "COMPOSE,compose#hash8" and
// their components come with the group, so they read "ratio: SUM o_totalprice / COUNT *".
function measureLabel(m: string, g: MetricViewGroup): string {
  const [func = "", token = ""] = m.split(",");
  if (func === "COMPOSE") {
    const components = g.composed_components?.[token] ?? [];
    return components.length > 0
      ? `ratio: ${components.map(formatMeasureComponent).join(" / ")}`
      : "composed ratio";
  }
  const parts = m.split(",");
  const col =
    parts
      .slice(1)
      .filter((p) => p && p !== "default")
      .map((p) => p.replace(/#[0-9a-f]{8}$/, "").replace(/\+/g, " + "))
      .join(", ") || "*";
  return `${func}(${col})`;
}

function groupDescription(g: MetricViewGroup): string {
  if (g.description) return g.description;
  const sourceTables = g.source_tables ?? [];
  const tables = sourceTables.map((t) => t.split(".").pop() || t).join(" + ");
  const parts: string[] = [];
  if (sourceTables.length > 1) {
    parts.push(`Queries joining ${tables}`);
  } else {
    parts.push(`Queries on ${tables}`);
  }
  const measures = g.measures ?? [];
  if (measures.length > 0) {
    const measuresList = measures.map((m) => measureLabel(m, g)).join(", ");
    parts.push(`computing ${measuresList}`);
  }
  const dims = g.dimensions ?? [];
  if (dims.length > 0) parts.push(`grouped by ${dims.join(", ")}`);
  parts.push(`- seen ${formatNumber(g.total_frequency)} times`);
  return parts.join(", ") + ".";
}

function formatWaste(sec: number): string {
  if (sec < 3600) return `${Math.round(sec / 60)} min`;
  return `${(sec / 3600).toFixed(1)} hours`;
}

export default function Explorer() {
  const [groupLimit, setGroupLimit] = useState(GROUP_PAGE_SIZE);
  const [patternLimit, setPatternLimit] = useState(PATTERN_PAGE_SIZE);
  const [selectedGroup, setSelectedGroup] = useState<MetricViewGroup | null>(null);
  const [selectedPattern, setSelectedPattern] = useState<PatternItem | null>(null);
  const [expandedExample, setExpandedExample] = useState<number | null>(null);
  const [toast, setToast] = useState<{ type: "success" | "error"; msg: string } | null>(null);
  const navigate = useNavigate();
  const location = useLocation();
  const navState = location.state as { groupId?: string; patternId?: string } | null;

  const [pipelineFilter, setPipelineFilter] = useState<number | undefined>(undefined);
  const { data: pipelinesData } = useQuery({ queryKey: ["discovery-pipelines"], queryFn: fetchDiscoveryPipelines });
  const { data: groupsData, isLoading: groupsLoading } = useQuery({
    queryKey: ["metric-view-groups", groupLimit, pipelineFilter],
    queryFn: () => fetchMetricViewGroups({ limit: groupLimit, pipelineId: pipelineFilter }),
  });

  const { data: patternsData, isLoading: patternsLoading } = useQuery({
    queryKey: ["patterns", patternLimit],
    queryFn: () => fetchPatterns({ limit: patternLimit }),
  });

  const { data: examplesData, isLoading: examplesLoading } = useQuery({
    queryKey: ["metric-view-examples", selectedGroup?.group_id],
    queryFn: () => fetchMetricViewExamples(selectedGroup!.group_id, { limit: EXAMPLE_LIMIT }),
    enabled: !!selectedGroup,
  });

  const generateMutation = useMutation({
    mutationFn: (groupId: string) =>
      generateMV({ group_id: groupId, generation_type: "METRIC_VIEW" }),
    onSuccess: (res, groupId) => {
      setToast({ type: "success", msg: "Metric view YAML generated! Check MV Workflow." });
      navigate("/workflow", {
        state: {
          groupId,
          generated: {
            mvStatusId: res.mv_status_id,
            mvName: res.mv_name,
            ddl: res.ddl,
          },
        },
      });
    },
    onError: (err) => {
      setToast({ type: "error", msg: err instanceof Error ? err.message : "Generation failed" });
    },
  });

  const groups: MetricViewGroup[] = useMemo(() => groupsData?.groups ?? [], [groupsData]);
  const patterns: PatternItem[] = useMemo(() => patternsData?.patterns ?? [], [patternsData]);
  const groupsTotal = groupsData?.total ?? groups.length;
  const patternsTotal = patternsData?.total ?? patterns.length;
  const canLoadMoreGroups = groups.length < groupsTotal;
  const canLoadMorePatterns = patterns.length < patternsTotal;
  const examples: PatternExample[] = examplesData?.examples ?? [];

  /* eslint-disable react-hooks/set-state-in-effect */
  useEffect(() => {
    if (!navState) return;
    if (navState.groupId && groups.length > 0) {
      const group = groups.find((g) => g.group_id === navState.groupId);
      if (group && selectedGroup?.group_id !== group.group_id) {
        setSelectedGroup(group);
        setSelectedPattern(null);
        setExpandedExample(null);
      } else if (!group && !groupsLoading && canLoadMoreGroups) {
        setGroupLimit((prev) => prev + GROUP_PAGE_SIZE);
      }
      return;
    }
    if (navState.patternId && patterns.length > 0) {
      const pattern = patterns.find((p) => p.pattern_id === navState.patternId);
      if (pattern && selectedPattern?.pattern_id !== pattern.pattern_id) {
        setSelectedPattern(pattern);
        setSelectedGroup(null);
      } else if (!pattern && !patternsLoading && canLoadMorePatterns) {
        setPatternLimit((prev) => prev + PATTERN_PAGE_SIZE);
      }
    }
  }, [
    navState,
    groups,
    groupsLoading,
    canLoadMoreGroups,
    patterns,
    patternsLoading,
    canLoadMorePatterns,
    selectedGroup?.group_id,
    selectedPattern?.pattern_id,
  ]);
  /* eslint-enable react-hooks/set-state-in-effect */

  return (
    <div className="flex h-full min-h-0 w-full relative">
      {/* Left panel */}
      <div className="flex w-80 shrink-0 flex-col border-r border">
        <div className="flex flex-col h-full">
          {(pipelinesData?.pipelines.length ?? 0) > 1 ? (
            <label className="block px-3 py-2 border-b">
              <span className="text-xs font-medium text-muted-foreground">Pipeline</span>
              <select
                value={pipelineFilter ?? ""}
                onChange={(e) => {
                  setPipelineFilter(e.target.value ? Number(e.target.value) : undefined);
                  setSelectedGroup(null);
                }}
                className="mt-1 block w-full bg-background border rounded-md px-2 py-1.5 text-sm"
              >
                <option value="">All pipelines</option>
                {(pipelinesData?.pipelines ?? []).map((p) => (
                  <option key={p.id} value={p.id}>
                    {p.name}
                  </option>
                ))}
              </select>
            </label>
          ) : null}
          <ScrollArea className="flex-1 min-h-0">
              {groupsLoading ? (
                <div className="p-8 text-center text-muted-foreground">Loading groups...</div>
              ) : groups.length === 0 ? (
                <div className="p-8 text-center text-muted-foreground text-sm">
                  No metric view groups yet. Run a discovery pipeline first.
                </div>
              ) : (
                <>
                  {groups.map((g) => (
                    <div
                      key={g.group_id}
                      onClick={() => {
                        setSelectedGroup(g);
                        setSelectedPattern(null);
                        setExpandedExample(null);
                      }}
                      className={`px-4 py-3 border-b border cursor-pointer hover:bg-muted transition-colors ${
                        selectedGroup?.group_id === g.group_id ? "bg-accent border-l-2 border-l-primary" : ""
                      }`}
                    >
                      <div className="flex items-center gap-2 mb-1">
                        <Database size={14} className="text-primary shrink-0" />
                        <span className="text-sm font-medium text-foreground truncate">
                          {groupDisplayName(g)}
                        </span>
                      </div>
                      <div className="flex gap-3 text-xs text-muted-foreground items-center">
                        <span>{g.num_patterns_merged} patterns</span>
                        <span>{g.dimensions.length} dims</span>
                        <span className="text-primary font-medium">
                          {formatNumber(g.total_frequency)} queries
                        </span>
                        {g.group_state && g.group_state !== "ACTIVE" && g.group_state !== "SUGGESTED" && (
                          <Badge variant={g.group_state === "COVERED" || g.group_state === "FINALIZED" ? "success" : g.group_state === "STALE" ? "warning" : "secondary"} className="text-[10px] px-1.5 py-0">
                            {g.group_state}
                          </Badge>
                        )}
                      </div>
                    </div>
                  ))}
                  <div className="px-4 py-3 border-t border bg-card/60">
                    <div className="flex items-center justify-between gap-3">
                      <span className="text-xs text-muted-foreground">
                        Showing {formatNumber(groups.length)} of {formatNumber(groupsTotal)} groups
                      </span>
                      {canLoadMoreGroups && (
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={() => setGroupLimit((prev) => prev + GROUP_PAGE_SIZE)}
                        >
                          Load More
                        </Button>
                      )}
                    </div>
                  </div>
                </>
              )}
          </ScrollArea>
        </div>
      </div>

      {/* Right panel - detail */}
      <div className="min-h-0 min-w-0 flex-1 overflow-y-auto bg-card p-6">
        {toast && (
          <div
            className={`mb-4 flex items-center gap-2 px-4 py-3 rounded-lg text-sm border ${
              toast.type === "error"
                ? "bg-destructive/10 text-foreground border-destructive/20"
                : "bg-primary/10 text-foreground border-primary/20"
            }`}
          >
            {toast.type === "error" ? (
              <AlertCircle size={16} className="text-destructive" />
            ) : (
              <Zap size={16} />
            )}
            {toast.msg}
          </div>
        )}

        {/* Empty state */}
        {!selectedGroup && !selectedPattern && (
          <div className="flex items-center justify-center h-full text-muted-foreground text-sm">
            <div className="text-center">
              <Layers size={40} className="mx-auto mb-3 text-muted-foreground/50" />
              <p>Select a metric view group or pattern to see details</p>
            </div>
          </div>
        )}

        {/* ========= GROUP DETAIL ========= */}
        {selectedGroup && (
          <div>
            {/* Header + action */}
            <div className="flex items-start justify-between mb-4">
              <div>
                <h2 className="text-xl font-bold text-foreground">
                  {groupDisplayName(selectedGroup)}
                </h2>
                <p className="text-sm text-muted-foreground mt-1 max-w-2xl">
                  {groupDescription(selectedGroup)}
                </p>
              </div>
              <Button
                onClick={() => generateMutation.mutate(selectedGroup.group_id)}
                disabled={generateMutation.isPending}
                className="shrink-0"
              >
                {generateMutation.isPending ? (
                  <Loader2 size={16} className="animate-spin" />
                ) : (
                  <Zap size={16} />
                )}
                {generateMutation.isPending ? "Generating…" : "Generate Metric View"}
              </Button>
            </div>

            {/* Impact stats */}
            <div className="grid grid-cols-4 gap-3 mb-6">
              <Card>
                <CardContent className="p-3">
                  <div className="flex items-center gap-2 text-muted-foreground text-xs mb-1">
                    <TrendingUp size={12} /> Compute Waste
                  </div>
                  <div className="text-lg font-bold text-foreground">
                    {formatWaste(selectedGroup.total_compute_waste)}
                  </div>
                </CardContent>
              </Card>
              <Card>
                <CardContent className="p-3">
                  <div className="flex items-center gap-2 text-muted-foreground text-xs mb-1">
                    <Clock size={12} /> Total Queries
                  </div>
                  <div className="text-lg font-bold text-foreground">
                    {formatNumber(selectedGroup.total_frequency)}
                  </div>
                </CardContent>
              </Card>
              <Card>
                <CardContent className="p-3">
                  <div className="flex items-center gap-2 text-muted-foreground text-xs mb-1">
                    <Layers size={12} /> Patterns Merged
                  </div>
                  <div className="text-lg font-bold text-foreground">
                    {selectedGroup.num_patterns_merged}
                  </div>
                </CardContent>
              </Card>
              <Card>
                <CardContent className="p-3">
                  <div className="flex items-center gap-2 text-muted-foreground text-xs mb-1">
                    <Zap size={12} /> Impact Score
                  </div>
                  <div className="text-lg font-bold text-foreground">
                    {formatNumber(selectedGroup.total_impact)}
                  </div>
                </CardContent>
              </Card>
            </div>

            {/* Feature breakdown */}
            <Card className="mb-6">
              <CardContent className="p-5">
                <h3 className="text-sm font-semibold text-foreground mb-4">Pattern Structure</h3>

                {/* Tables */}
                <div className="mb-3">
                  <span className="text-xs font-medium text-muted-foreground uppercase tracking-wide">
                    Source Tables
                  </span>
                  <div className="flex flex-wrap gap-2 mt-1">
                    {(selectedGroup.source_tables ?? []).map((t) => (
                      <Badge key={t} variant="secondary" className="font-mono">
                        {t}
                      </Badge>
                    ))}
                  </div>
                </div>

                {/* Joins */}
                {(selectedGroup.join_features ?? []).length > 0 && (
                  <div className="mb-3">
                    <span className="text-xs font-medium text-muted-foreground uppercase tracking-wide">
                      Joins
                    </span>
                    <div className="flex flex-wrap gap-2 mt-1">
                      {(selectedGroup.join_features ?? []).map((j) => (
                        <Badge key={j} variant="outline" className="font-mono">
                          {j}
                        </Badge>
                      ))}
                    </div>
                  </div>
                )}

                {/* Dimensions */}
                <div className="mb-3">
                  <span className="text-xs font-medium text-muted-foreground uppercase tracking-wide">
                    Dimensions ({(selectedGroup.dimensions ?? []).length})
                  </span>
                  <div className="flex flex-wrap gap-2 mt-1">
                    {(selectedGroup.dimensions ?? []).length > 0 ? (
                      (selectedGroup.dimensions ?? []).map((d) => (
                        <Badge key={d} variant="info">
                          {d}
                        </Badge>
                      ))
                    ) : (
                      <span className="text-xs text-muted-foreground italic">No dimensions detected</span>
                    )}
                  </div>
                </div>

                {/* Measures */}
                <div>
                  <span className="text-xs font-medium text-muted-foreground uppercase tracking-wide">
                    Measures ({(selectedGroup.measures ?? []).length})
                  </span>
                  <div className="flex flex-wrap gap-2 mt-1">
                    {(selectedGroup.measures ?? []).length > 0 ? (
                      (selectedGroup.measures ?? []).map((m) => (
                        // Derived tokens look like "a+b#1a2b3c4d": shown as "a + b" without the hash.
                        <Badge key={m} variant="success">
                          {measureLabel(m, selectedGroup)}
                        </Badge>
                      ))
                    ) : (
                      <span className="text-xs text-muted-foreground italic">No measures detected</span>
                    )}
                  </div>
                </div>
              </CardContent>
            </Card>

            {/* Example queries from member patterns */}
            <Card className="mb-6">
              <CardContent className="p-5">
                <h3 className="text-sm font-semibold text-foreground mb-3">
                  Example Queries from Query History
                </h3>
                {examplesLoading ? (
                  <div className="text-sm text-muted-foreground py-4 text-center">
                    <Loader2 size={16} className="inline animate-spin mr-2" />
                    Loading examples...
                  </div>
                ) : examples.length === 0 ? (
                  <p className="text-sm text-muted-foreground py-4 text-center">
                    No example queries available
                  </p>
                ) : (
                  <div className="space-y-2">
                    {examples.map((ex, i) => (
                      <div key={i} className="border rounded-lg overflow-hidden">
                        <button
                          onClick={() => setExpandedExample(expandedExample === i ? null : i)}
                          className="w-full flex items-center justify-between px-4 py-2.5 text-left hover:bg-muted transition-colors"
                        >
                          <div className="flex items-center gap-3 min-w-0">
                            <Code size={14} className="text-muted-foreground shrink-0" />
                            <span className="text-sm text-foreground truncate">
                              Pattern {ex.pattern_id}
                            </span>
                            <span className="text-xs text-muted-foreground shrink-0">
                              freq: {ex.frequency} &middot; {ex.avg_duration_sec.toFixed(1)}s &middot;
                              impact: {formatNumber(ex.impact_score)}
                            </span>
                          </div>
                          {expandedExample === i ? (
                            <ChevronDown size={14} className="text-muted-foreground" />
                          ) : (
                            <ChevronRight size={14} className="text-muted-foreground" />
                          )}
                        </button>
                        {expandedExample === i && (
                          <div className="border-t border">
                            <SqlPreview code={ex.sql} maxHeight="240px" />
                          </div>
                        )}
                      </div>
                    ))}
                  </div>
                )}
              </CardContent>
            </Card>

            {/* YAML Preview if already generated */}
            {selectedGroup.metric_view_yaml && (
              <Card className="mb-6">
                <CardContent className="p-5">
                  <h3 className="text-sm font-semibold text-foreground mb-2">
                    Generated Metric View
                  </h3>
                  <SqlPreview code={selectedGroup.metric_view_yaml} />
                </CardContent>
              </Card>
            )}

            {/* Footer */}
            <div className="px-4 py-3 bg-muted rounded-lg text-sm flex items-center gap-4 flex-wrap">
              <span className="text-muted-foreground">Status:</span>
              <Badge
                variant={
                  selectedGroup.status === "SUGGESTED"
                    ? "secondary"
                    : selectedGroup.status === "GENERATION_FAILED"
                      ? "warning"
                    : selectedGroup.status === "PREVIEWING"
                      ? "info"
                      : "success"
                }
              >
                {selectedGroup.status}
              </Badge>
              {selectedGroup.group_state && (
                <>
                  <span className="text-muted-foreground">Lifecycle:</span>
                  <Badge variant={
                    selectedGroup.group_state === "ACTIVE" ? "info" :
                    selectedGroup.group_state === "COVERED" || selectedGroup.group_state === "FINALIZED" ? "success" :
                    selectedGroup.group_state === "STALE" || selectedGroup.group_state === "INVALID" ? "warning" : "secondary"
                  }>
                    {selectedGroup.group_state}
                  </Badge>
                </>
              )}
              {selectedGroup.suppression_reason && (
                <span className="text-xs text-muted-foreground italic">{selectedGroup.suppression_reason}</span>
              )}
              <span className="text-muted-foreground">Group:</span>
              <span className="font-mono text-xs text-foreground">{selectedGroup.group_id}</span>
            </div>
          </div>
        )}

        {/* ========= RAW PATTERN DETAIL ========= */}
        {selectedPattern && (
          <div>
            <h2 className="text-xl font-bold text-foreground mb-2">Pattern Detail</h2>
            <p className="text-sm text-muted-foreground font-mono mb-4">{selectedPattern.pattern_id}</p>

            <div className="grid grid-cols-4 gap-3 mb-6">
              <Card>
                <CardContent className="p-3">
                  <div className="text-xs text-muted-foreground mb-1">Frequency</div>
                  <div className="text-lg font-bold text-foreground">{selectedPattern.frequency}</div>
                </CardContent>
              </Card>
              <Card>
                <CardContent className="p-3">
                  <div className="text-xs text-muted-foreground mb-1">Avg Duration</div>
                  <div className="text-lg font-bold text-foreground">
                    {selectedPattern.avg_duration_sec.toFixed(1)}s
                  </div>
                </CardContent>
              </Card>
              <Card>
                <CardContent className="p-3">
                  <div className="text-xs text-muted-foreground mb-1">Compute Waste</div>
                  <div className="text-lg font-bold text-foreground">
                    {formatWaste(selectedPattern.compute_waste_sec)}
                  </div>
                </CardContent>
              </Card>
              <Card>
                <CardContent className="p-3">
                  <div className="text-xs text-muted-foreground mb-1">Impact</div>
                  <div className="text-lg font-bold text-foreground">
                    {formatNumber(selectedPattern.impact_score)}
                  </div>
                </CardContent>
              </Card>
            </div>

            {/* Feature path - SPJG colors stay semantic (rule 10) */}
            {selectedPattern.feature_path != null && (
              <Card className="mb-6">
                <CardContent className="p-5">
                  <h3 className="text-sm font-semibold text-foreground mb-3">SPJG Feature Path</h3>
                  <div className="flex flex-wrap gap-2">
                    {((): string[] => {
                      try {
                        if (Array.isArray(selectedPattern.feature_path))
                          return selectedPattern.feature_path as string[];
                        if (typeof selectedPattern.feature_path === "string")
                          return JSON.parse(selectedPattern.feature_path);
                        return [];
                      } catch {
                        return [];
                      }
                    })().map((f: string, i: number) => {
                      const type = f.split(":")[0];
                      const colorMap: Record<string, string> = {
                        J: "bg-gray-100 text-gray-800",
                        G: "bg-blue-100 text-blue-700",
                        A: "bg-green-100 text-green-700",
                        W: "bg-amber-100 text-amber-700",
                        P: "bg-red-100 text-red-700",
                      };
                      return (
                        <span
                          key={i}
                          className={`px-2 py-1 rounded text-xs font-mono ${colorMap[type] || "bg-gray-50 text-gray-600"}`}
                        >
                          {f}
                        </span>
                      );
                    })}
                  </div>
                </CardContent>
              </Card>
            )}

            {/* Example SQL */}
            {selectedPattern.example_sql && (
              <Card className="mb-6">
                <CardContent className="p-5">
                  <h3 className="text-sm font-semibold text-foreground mb-2">Example Query</h3>
                  <SqlPreview code={selectedPattern.example_sql} />
                </CardContent>
              </Card>
            )}
          </div>
        )}
      </div>
    </div>
  );
}
