import { useMemo, useState } from "react";
import { Link, useNavigate } from "react-router-dom";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { Pause, Pencil, Play, Plus, Trash2, Loader2, AlertCircle } from "lucide-react";
import {
  createDiscoveryPipeline,
  deleteDiscoveryPipeline,
  fetchConfig,
  fetchDiscoveryPipelines,
  pauseDiscoveryPipeline,
  triggerPipeline,
  updateDiscoveryPipeline,
  type DiscoveryPipeline,
  type DiscoveryPipelineInput,
} from "@/api/client";
import { useIsAdmin } from "@/api/useIsAdmin";
import PipelineDialog, { type PipelineDialogValue } from "@/components/PipelineDialog";
import StatusBadge from "@/components/StatusBadge";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from "@/components/ui/dialog";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table";
import { cronToEnglish } from "@/pages/discoveryFields";

const DEFAULT_CRON = "0 0 3 * * ?";

function scopeLabel(settings: Record<string, string>): string {
  const catalog = (settings.default_catalog || "").trim();
  const schema = (settings.default_schema || "").trim();
  if (!catalog && !schema) return "All catalogs";
  return [catalog || "*", schema || "*"].join(".");
}

function errorText(err: unknown): string {
  return err instanceof Error ? err.message : "The request failed";
}

export default function Pipelines() {
  const { isAdmin } = useIsAdmin();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  const [dialog, setDialog] = useState<{ mode: "create" | "edit"; pipeline?: DiscoveryPipeline } | null>(null);
  const [dialogError, setDialogError] = useState<string | null>(null);
  const [toDelete, setToDelete] = useState<DiscoveryPipeline | null>(null);
  const [message, setMessage] = useState<string | null>(null);

  const { data, isLoading } = useQuery({
    queryKey: ["discovery-pipelines"],
    queryFn: fetchDiscoveryPipelines,
    refetchInterval: (q) => (q.state.data?.pipelines.some((p) => p.status === "PROVISIONING") ? 4000 : false),
  });
  const { data: configData } = useQuery({ queryKey: ["config"], queryFn: fetchConfig });
  const settingKeys = useMemo(() => data?.setting_keys ?? [], [data]);

  const refresh = () => queryClient.invalidateQueries({ queryKey: ["discovery-pipelines"] });

  const saveMutation = useMutation({
    mutationFn: (value: DiscoveryPipelineInput & { name: string }) =>
      dialog?.mode === "edit" && dialog.pipeline
        ? updateDiscoveryPipeline(dialog.pipeline.id, value)
        : createDiscoveryPipeline(value),
    onSuccess: () => {
      setDialog(null);
      refresh();
    },
    onError: (err) => setDialogError(errorText(err)),
  });
  const pauseMutation = useMutation({
    mutationFn: (p: DiscoveryPipeline) => pauseDiscoveryPipeline(p.id, !p.paused),
    onSuccess: refresh,
    onError: (err) => setMessage(errorText(err)),
  });
  const deleteMutation = useMutation({
    mutationFn: (p: DiscoveryPipeline) => deleteDiscoveryPipeline(p.id),
    onSuccess: () => {
      setToDelete(null);
      refresh();
    },
    onError: (err) => setMessage(errorText(err)),
  });
  const runMutation = useMutation({
    mutationFn: (p: DiscoveryPipeline) => triggerPipeline({ pipeline_id: p.id }),
    onSuccess: (res) => navigate(`/pipeline/${res.run.run_id}`),
    onError: (err) => setMessage(errorText(err)),
  });

  const dialogInitial: PipelineDialogValue = useMemo(() => {
    if (dialog?.mode === "edit" && dialog.pipeline) {
      const p = dialog.pipeline;
      return { name: p.name, settings: { ...p.settings }, schedule_cron: p.schedule_cron, paused: p.paused };
    }
    const current: Record<string, string> = {};
    for (const item of configData?.items ?? []) {
      if (settingKeys.includes(item.key)) current[item.key] = item.value;
    }
    return { name: "", settings: current, schedule_cron: DEFAULT_CRON, paused: true };
  }, [dialog, configData, settingKeys]);

  const blocked = data?.create_blocked_reason ?? null;

  return (
    <div className="p-6 lg:p-8 max-w-6xl mx-auto">
      <div className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-foreground">Discovery pipelines</h1>
          <p className="text-sm text-muted-foreground mt-1">
            Each pipeline mines its own scope on its own schedule. The Default pipeline is the bundle's discovery job.
          </p>
        </div>
        <Button
          onClick={() => {
            setDialogError(null);
            setDialog({ mode: "create" });
          }}
          disabled={!isAdmin || Boolean(blocked)}
          title={blocked ?? undefined}
        >
          <Plus size={16} />
          Create pipeline
        </Button>
      </div>

      {blocked && isAdmin ? (
        <div className="mb-4 flex items-start gap-2 px-4 py-3 rounded-lg text-sm border bg-muted/40 text-foreground">
          <AlertCircle size={16} className="mt-0.5 shrink-0" />
          {blocked}
        </div>
      ) : null}
      {message ? (
        <div className="mb-4 flex items-start gap-2 px-4 py-3 rounded-lg text-sm bg-destructive/10 text-destructive border border-destructive/20">
          <AlertCircle size={16} className="mt-0.5 shrink-0" />
          {message}
          <button className="ml-auto text-xs underline" onClick={() => setMessage(null)}>
            Dismiss
          </button>
        </div>
      ) : null}

      <Card>
        <CardHeader>
          <CardTitle>Pipelines</CardTitle>
        </CardHeader>
        <CardContent>
          {isLoading ? (
            <p className="text-sm text-muted-foreground">Loading pipelines...</p>
          ) : (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Name</TableHead>
                  <TableHead>Scope</TableHead>
                  <TableHead>Schedule</TableHead>
                  <TableHead>Last run</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead className="text-right">Actions</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {(data?.pipelines ?? []).map((p) => (
                  <TableRow key={p.id}>
                    <TableCell className="text-foreground font-medium">
                      {p.name} {p.is_default ? <Badge variant="secondary">Default</Badge> : null}
                    </TableCell>
                    <TableCell className="font-mono text-xs">{scopeLabel(p.settings)}</TableCell>
                    <TableCell className="text-sm">
                      {p.paused ? <Badge variant="secondary">Paused</Badge> : cronToEnglish(p.schedule_cron)}
                    </TableCell>
                    <TableCell className="text-sm">
                      {p.last_run ? (
                        <Link to={`/pipeline/${p.last_run.run_id}`} className="inline-flex items-center gap-2 hover:underline">
                          <StatusBadge status={p.last_run.status} />
                          {new Date(p.last_run.started_at).toLocaleString()}
                        </Link>
                      ) : (
                        <span className="text-muted-foreground">Never</span>
                      )}
                    </TableCell>
                    <TableCell>
                      <span title={p.error ?? undefined}>
                        <StatusBadge status={p.status} />
                      </span>
                    </TableCell>
                    <TableCell className="text-right whitespace-nowrap">
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={!isAdmin || p.status !== "READY" || runMutation.isPending}
                        onClick={() => runMutation.mutate(p)}
                      >
                        <Play size={14} /> Run now
                      </Button>{" "}
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={!isAdmin}
                        onClick={() => {
                          setDialogError(null);
                          setDialog({ mode: "edit", pipeline: p });
                        }}
                      >
                        <Pencil size={14} /> Edit
                      </Button>{" "}
                      <Button
                        size="sm"
                        variant="outline"
                        disabled={!isAdmin || pauseMutation.isPending}
                        onClick={() => pauseMutation.mutate(p)}
                      >
                        {p.paused ? <Play size={14} /> : <Pause size={14} />} {p.paused ? "Resume" : "Pause"}
                      </Button>{" "}
                      {!p.is_default ? (
                        <Button size="sm" variant="destructive" disabled={!isAdmin} onClick={() => setToDelete(p)}>
                          <Trash2 size={14} /> Delete
                        </Button>
                      ) : null}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </CardContent>
      </Card>

      <PipelineDialog
        open={dialog !== null}
        onOpenChange={(open) => (open ? null : setDialog(null))}
        mode={dialog?.mode ?? "create"}
        initial={dialogInitial}
        settingKeys={settingKeys}
        nameLocked={Boolean(dialog?.pipeline?.is_default)}
        saving={saveMutation.isPending}
        error={dialogError}
        onSave={(value) => {
          setDialogError(null);
          saveMutation.mutate(value);
        }}
      />

      <Dialog open={toDelete !== null} onOpenChange={(open) => (open ? null : setToDelete(null))}>
        <DialogContent className="max-w-md">
          <DialogHeader>
            <DialogTitle>Delete {toDelete?.name}?</DialogTitle>
            <DialogDescription>
              Its runs are stopped and its job is deleted. Candidates only this pipeline found are archived; metric
              views already created stay.
            </DialogDescription>
          </DialogHeader>
          <DialogFooter>
            <Button variant="outline" onClick={() => setToDelete(null)} disabled={deleteMutation.isPending}>
              Cancel
            </Button>
            <Button
              variant="destructive"
              disabled={deleteMutation.isPending}
              onClick={() => toDelete && deleteMutation.mutate(toDelete)}
            >
              {deleteMutation.isPending ? <Loader2 size={14} className="animate-spin" /> : <Trash2 size={14} />}
              Delete pipeline
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </div>
  );
}
