import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Database, ChevronDown, ChevronUp } from "lucide-react";
import { fetchMVList, fetchMVDetail, type MVStatusItem } from "@/api/client";
import StatusBadge from "@/components/StatusBadge";
import SqlPreview from "@/components/SqlPreview";
import { Card, CardContent } from "@/components/ui/card";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

export default function Management() {
  const [statusFilter, setStatusFilter] = useState<string>("");
  const [usageFilter, setUsageFilter] = useState<string>("");
  const [expandedId, setExpandedId] = useState<number | null>(null);

  const params = new URLSearchParams();
  if (statusFilter) params.set("status", statusFilter);

  const { data, isLoading } = useQuery({
    queryKey: ["mv-list", statusFilter],
    queryFn: () => fetchMVList(params.toString()),
  });

  const { data: detail } = useQuery({
    queryKey: ["mv-detail", expandedId],
    queryFn: () => fetchMVDetail(expandedId!),
    enabled: expandedId !== null,
  });

  const statuses = [
    "",
    "CANDIDATE",
    "PREVIEWING",
    "CREATING",
    "VALIDATING",
    "CREATED",
    "VALIDATED",
    "PARTIALLY_VALIDATED",
    "NOT_VALIDATED",
    "VALIDATION_FAILED",
    "FINALIZED",
    "FAILED",
    "REJECTED",
    "DEPRECATED",
  ];
  const usageStates = ["", "ACTIVE", "NEW", "AT_RISK_UNUSED", "UNUSED", "REGRESSED", "UNKNOWN"];
  const items = (data?.items ?? []).filter((mv) => !usageFilter || mv.usage_state === usageFilter);

  return (
    <div className="p-6 lg:p-8 max-w-7xl mx-auto">
      <div className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-foreground">MV Management</h1>
          <p className="text-sm text-muted-foreground mt-1">
            Track and manage all metric views across their lifecycle
          </p>
        </div>
        <div className="flex items-center gap-2">
          <label className="text-sm text-muted-foreground">Status:</label>
          <select
            value={statusFilter}
            onChange={(e) => setStatusFilter(e.target.value)}
            className="bg-background border rounded-md px-3 py-2 text-sm"
          >
            {statuses.map((s) => (
              <option key={s} value={s}>
                {s || "All"}
              </option>
            ))}
          </select>
          <label className="text-sm text-muted-foreground ml-3">Usage:</label>
          <select
            value={usageFilter}
            onChange={(e) => setUsageFilter(e.target.value)}
            className="bg-background border rounded-md px-3 py-2 text-sm"
          >
            {usageStates.map((s) => (
              <option key={s} value={s}>
                {s || "All"}
              </option>
            ))}
          </select>
        </div>
      </div>

      <Card>
        {isLoading ? (
          <CardContent className="p-8 text-center text-muted-foreground">Loading...</CardContent>
        ) : !items.length ? (
          <CardContent className="p-12 text-center text-muted-foreground">
            <Database size={40} className="mx-auto mb-3 text-muted-foreground" />
            <p className="text-lg mb-1">No metric views yet</p>
            <p className="text-sm">Start by generating MVs from the Pattern Explorer.</p>
          </CardContent>
        ) : (
          <CardContent className="p-0">
            <Table>
            <TableHeader>
              <TableRow>
                <TableHead>MV Name</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>Type</TableHead>
                <TableHead>Usage</TableHead>
                <TableHead>Rewrite</TableHead>
                <TableHead>Created</TableHead>
                <TableHead>Created By</TableHead>
                <TableHead className="w-10"></TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {items.map((mv) => (
                <MvRow
                  key={mv.id}
                  mv={mv}
                  expanded={expandedId === mv.id}
                  detail={expandedId === mv.id ? (detail ?? null) : null}
                  onToggle={() => setExpandedId(expandedId === mv.id ? null : mv.id)}
                />
              ))}
            </TableBody>
          </Table>
          </CardContent>
        )}
      </Card>

      <div className="mt-3 text-sm text-muted-foreground">
        {data ? `${items.length} shown / ${data.total} metric views total` : ""}
      </div>
    </div>
  );
}

function MvRow({
  mv,
  expanded,
  detail,
  onToggle,
}: {
  mv: MVStatusItem;
  expanded: boolean;
  detail: Record<string, unknown> | null;
  onToggle: () => void;
}) {
  return (
    <>
      <TableRow className="cursor-pointer" onClick={onToggle}>
        <TableCell className="font-medium">{mv.mv_name}</TableCell>
        <TableCell>
          <StatusBadge status={mv.status} />
        </TableCell>
          <TableCell className="text-muted-foreground">{mv.generation_type}</TableCell>
          <TableCell>
            <StatusBadge status={mv.usage_state || "UNKNOWN"} />
          </TableCell>
          <TableCell className="text-muted-foreground">
            {mv.rewrite_probe_status ? `${mv.rewrite_probe_status}${mv.rewrite_hit_rate != null ? ` (${Math.round(mv.rewrite_hit_rate * 100)}%)` : ""}` : "-"}
          </TableCell>
        <TableCell className="text-muted-foreground">
          {mv.created_at ? new Date(mv.created_at).toLocaleDateString() : "-"}
        </TableCell>
        <TableCell className="text-muted-foreground">{mv.created_by || "-"}</TableCell>
        <TableCell className="text-muted-foreground">
          {expanded ? <ChevronUp size={16} /> : <ChevronDown size={16} />}
        </TableCell>
      </TableRow>
      {expanded && (
        <TableRow>
          <TableCell colSpan={8} className="bg-muted/50 px-6 py-4">
            <div className="space-y-3">
              <div>
                <h4 className="text-sm font-medium text-foreground mb-1">DDL</h4>
                <SqlPreview code={mv.ddl} maxHeight="200px" />
              </div>
              {mv.error_message && (
                <div className="bg-destructive/10 border border-destructive/20 rounded-lg p-3 text-sm text-destructive">
                  {mv.error_message}
                </div>
              )}
              {detail && Array.isArray((detail as { validations?: unknown[] }).validations) && (detail as { validations: unknown[] }).validations.length > 0 && (
                <div>
                  <h4 className="text-sm font-medium text-foreground mb-1">Validation History</h4>
                  <div className="space-y-2">
                    {((detail as Record<string, unknown>).validations as Array<{
                      outcome: string;
                      reason: string | null;
                      row_count_baseline: number | null;
                      row_count_mv: number | null;
                      run_at: string | null;
                    }>).map((v, i) => (
                      <div key={i} className="flex items-center gap-3 text-sm">
                        <StatusBadge status={v.outcome} />
                        <span className="text-muted-foreground">
                          {v.row_count_baseline != null && v.row_count_mv != null
                            ? `Rows: ${v.row_count_baseline}/${v.row_count_mv}`
                            : ""}
                          {v.reason ? ` | ${v.reason}` : ""}
                        </span>
                        <span className="text-muted-foreground text-xs">
                          {v.run_at ? new Date(v.run_at).toLocaleString() : ""}
                        </span>
                      </div>
                    ))}
                  </div>
                </div>
              )}
              <div className="flex gap-2 text-xs text-muted-foreground">
                {mv.usage_state && <span>Usage: {mv.usage_state}</span>}
                {mv.rewrite_probe_status && <span>| Rewrite: {mv.rewrite_probe_status}{mv.rewrite_hit_rate != null ? ` (${Math.round(mv.rewrite_hit_rate * 100)}%)` : ""}</span>}
                {mv.refreshed_at && <span>Refreshed: {new Date(mv.refreshed_at).toLocaleString()}</span>}
                {mv.validated_at && <span>| Validated: {new Date(mv.validated_at).toLocaleString()}</span>}
                {mv.finalized_at && <span>| Finalized: {new Date(mv.finalized_at).toLocaleString()}</span>}
              </div>
            </div>
          </TableCell>
        </TableRow>
      )}
    </>
  );
}
