import { useIsAdmin } from "../api/useIsAdmin";
import { useState, useEffect } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { Link } from "react-router-dom";
import { Save, Loader2, Clock, Calendar, Check, AlertCircle, ChevronDown, Workflow } from "lucide-react";
import {
  fetchConfig,
  updateConfig,
  fetchPipelineRuns,
  fetchAdoptionSchedule,
  saveAdoptionSchedule,
  type ConfigItem,
  type PipelineRun,
} from "@/api/client";
import ConfigGroupCard from "@/components/ConfigGroupCard";
import StatusBadge from "@/components/StatusBadge";
import { ADVANCED_CONFIG_GROUPS, PRIMARY_CONFIG_GROUPS, cronToEnglish } from "@/pages/discoveryFields";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

// Same text as BROAD_CONSUMER_WARNING in app/backend/routes/settings.py. The save is never blocked by it.
const BROAD_CONSUMER_WARNING = "consumer_principals includes a broad group (account users or users). Every member can read each metric view with the owner's rights, so grant only groups allowed to see every source row the view exposes.";
const BROAD_CONSUMER_GROUPS = new Set(["account users", "users"]);

function includesBroadConsumerGroup(value: string): boolean {
  return value.split(",").some((part) => BROAD_CONSUMER_GROUPS.has(part.trim().replace(/\s+/g, " ").toLowerCase()));
}

// Admin only: the page renders this card for admins alone (the value is never returned to other callers).
function ConsumerAccessCard({
  value,
  onChange,
  savedWarnings,
}: {
  value: string;
  onChange: (value: string) => void;
  savedWarnings: string[];
}) {
  const showWarning = includesBroadConsumerGroup(value) || savedWarnings.length > 0;
  return (
    <Card>
      <CardHeader>
        <CardTitle>Consumer access</CardTitle>
        <p className="text-sm text-muted-foreground">Who can read the metric views this app creates</p>
      </CardHeader>
      <CardContent>
        <label className="block">
          <span className="text-sm font-medium text-foreground">Consumer principals</span>
          <p className="text-xs text-muted-foreground mt-0.5">
            Groups or users granted SELECT on each created metric view. They read the view with the owner&apos;s
            rights (the app service principal), so grant only principals allowed to see every source row the view
            exposes.
          </p>
          <input
            type="text"
            value={value}
            placeholder="finance-analysts, analyst@example.com"
            onChange={(e) => onChange(e.target.value)}
            className="mt-1 block w-full bg-background border rounded-md px-3 py-2 text-sm focus:ring-2 focus:ring-ring outline-none"
          />
        </label>
        {showWarning ? (
          <p role="alert" className="mt-3 flex items-start gap-2 text-sm text-amber-700 dark:text-amber-400">
            <AlertCircle size={16} className="mt-0.5 shrink-0" />
            <span>{BROAD_CONSUMER_WARNING}</span>
          </p>
        ) : null}
      </CardContent>
    </Card>
  );
}

const ADOPTION_SCHEDULE_PRESETS: { label: string; cron: string }[] = [
  { label: "Daily at 6 AM UTC", cron: "0 0 6 * * ?" },
  { label: "Daily at noon UTC", cron: "0 0 12 * * ?" },
  { label: "Manual only", cron: "manual" },
];

function AdoptionScheduleCard() {
  const { isAdmin } = useIsAdmin();
  const queryClient = useQueryClient();
  const [selectedCron, setSelectedCron] = useState<string | null>(null);
  const { data } = useQuery({
    queryKey: ["adoption-schedule"],
    queryFn: fetchAdoptionSchedule,
  });
  const activeCron = data?.cron || "manual";
  const pendingCron = selectedCron ?? activeCron;
  const changed = pendingCron !== activeCron;

  const saveMutation = useMutation({
    mutationFn: (cron: string) => saveAdoptionSchedule(cron),
    onSuccess: () => {
      setSelectedCron(null);
      queryClient.invalidateQueries({ queryKey: ["adoption-schedule"] });
    },
  });

  return (
    <Card className="mb-6">
      <CardHeader>
        <div className="flex items-center gap-2">
          <Calendar size={18} className="text-primary" />
          <CardTitle>Adoption Refresh Schedule</CardTitle>
        </div>
        <p className="text-sm text-muted-foreground">
          How often the adoption job reads query history and lineage for finalized metric views. It recommends
          materialization schedule changes but never changes a materialization itself.
        </p>
      </CardHeader>
      <CardContent>
        <div className="mb-4 flex items-center gap-2">
          <span className="text-xs font-medium text-muted-foreground uppercase tracking-wide">Active:</span>
          <Badge variant={activeCron === "manual" ? "secondary" : "success"} className="inline-flex items-center gap-1.5">
            <Clock size={12} />
            {cronToEnglish(activeCron)}
          </Badge>
        </div>
        <div className="grid grid-cols-1 sm:grid-cols-3 gap-2 mb-4">
          {ADOPTION_SCHEDULE_PRESETS.map((p) => (
            <button
              key={p.cron}
              onClick={() => setSelectedCron(p.cron)}
              className={`text-left px-3 py-2.5 rounded-lg border text-sm transition-all ${
                pendingCron === p.cron
                  ? "border-primary bg-accent text-foreground ring-1 ring-primary"
                  : "border bg-background text-foreground hover:bg-muted"
              }`}
            >
              <span className="font-medium block">{p.label}</span>
            </button>
          ))}
        </div>
        {changed && (
          <div className="flex items-center justify-between bg-accent border rounded-lg px-4 py-3">
            <div>
              <span className="text-sm font-medium text-foreground">New schedule: </span>
              <span className="text-sm text-muted-foreground">{cronToEnglish(pendingCron)}</span>
            </div>
            <Button onClick={() => saveMutation.mutate(pendingCron)} disabled={saveMutation.isPending || !isAdmin}>
              {saveMutation.isPending ? <Loader2 size={14} className="animate-spin" /> : <Check size={14} />}
              Apply Schedule
            </Button>
          </div>
        )}
        {saveMutation.error && (
          <p className="text-xs text-destructive mt-2">{(saveMutation.error as Error).message}</p>
        )}
      </CardContent>
    </Card>
  );
}

export default function Settings() {
  const { isAdmin } = useIsAdmin();
  const queryClient = useQueryClient();
  const [values, setValues] = useState<Record<string, string>>({});
  const [dirty, setDirty] = useState(false);
  const [advancedOpen, setAdvancedOpen] = useState(false);

  const { data: configData, isLoading: configLoading } = useQuery({
    queryKey: ["config"],
    queryFn: fetchConfig,
  });

  const { data: runsData } = useQuery({
    queryKey: ["pipeline-runs"],
    queryFn: fetchPipelineRuns,
  });

  /* eslint-disable react-hooks/set-state-in-effect */
  useEffect(() => {
    if (configData?.items) {
      const map: Record<string, string> = {};
      configData.items.forEach((c) => (map[c.key] = c.value));
      setValues(map);
      setDirty(false);
    }
  }, [configData]);

  /* eslint-enable react-hooks/set-state-in-effect */

  const saveMutation = useMutation({
    mutationFn: () => {
      const items: ConfigItem[] = Object.entries(values).map(([key, value]) => ({
        key,
        value,
        updated_at: null,
        updated_by: null,
      }));
      return updateConfig(items);
    },
    onSuccess: () => {
      setDirty(false);
      queryClient.invalidateQueries({ queryKey: ["config"] });
    },
  });

  const handleChange = (key: string, value: string) => {
    setValues((prev) => ({ ...prev, [key]: value }));
    setDirty(true);
  };

  if (configLoading) {
    return <div className="p-8 text-center text-muted-foreground">Loading settings...</div>;
  }

  return (
    <div className="p-6 lg:p-8 max-w-4xl mx-auto">
      <div className="flex items-center justify-between mb-6">
        <div>
          <h1 className="text-2xl font-bold text-foreground">Settings</h1>
          <p className="text-sm text-muted-foreground mt-1">Defaults for discovery pipelines, and MV generation</p>
        </div>
        <Button
          onClick={() => saveMutation.mutate()}
          disabled={!dirty || saveMutation.isPending || !isAdmin}
        >
          {saveMutation.isPending ? <Loader2 size={16} className="animate-spin" /> : <Save size={16} />}
          Save Changes
        </Button>
      </div>

      {/* Discovery runs and their schedules live on the pipelines */}
      <Card className="mb-6">
        <CardHeader>
          <div className="flex items-center gap-2">
            <Workflow size={18} className="text-primary" />
            <CardTitle>Discovery pipelines</CardTitle>
          </div>
          <p className="text-sm text-muted-foreground">
            Each discovery pipeline keeps its own copy of the discovery settings below, and its own schedule. A new
            pipeline starts from these values; the Dashboard offers to update a pipeline when they differ.
          </p>
        </CardHeader>
        <CardContent>
          <Link to="/pipelines" className="text-sm font-medium text-primary hover:underline">
            Open the Pipelines page
          </Link>
        </CardContent>
      </Card>

      {/* Adoption refresh schedule (refresh_mv_adoption job; recommends materialization changes only) */}
      <AdoptionScheduleCard />

      {/* Primary config */}
      <div className="space-y-6">
        {isAdmin ? (
          <ConsumerAccessCard
            value={values.consumer_principals ?? ""}
            onChange={(value) => handleChange("consumer_principals", value)}
            savedWarnings={saveMutation.data?.warnings ?? []}
          />
        ) : null}
        {PRIMARY_CONFIG_GROUPS.map((group) => (
          <ConfigGroupCard key={group.title} group={group} values={values} onChange={handleChange} />
        ))}
      </div>

      {/* Advanced: staging, Spark tuning, job compute, token schema */}
      <div className="mt-6 border border-border rounded-lg bg-muted/20 overflow-hidden">
        <button
          type="button"
          onClick={() => setAdvancedOpen((o) => !o)}
          className="w-full flex items-center justify-between gap-3 px-4 py-3 text-left hover:bg-muted/40 transition-colors"
        >
          <div>
            <span className="font-semibold text-foreground">Advanced settings</span>
            <p className="text-xs text-muted-foreground mt-0.5">
              Job compute, UC staging tables, Spark/serverless tuning, and token schema version
            </p>
          </div>
          <ChevronDown
            size={20}
            className={`text-muted-foreground shrink-0 transition-transform ${advancedOpen ? "rotate-180" : ""}`}
          />
        </button>
        {advancedOpen ? (
          <div className="space-y-6 px-4 pb-6 pt-2 border-t border-border">
            {ADVANCED_CONFIG_GROUPS.map((group) => (
              <ConfigGroupCard key={group.title} group={group} values={values} onChange={handleChange} />
            ))}
          </div>
        ) : null}
      </div>

      {/* Pipeline Run History */}
      <Card className="mt-8">
        <CardHeader>
          <CardTitle>Pipeline Run History</CardTitle>
        </CardHeader>
        <CardContent>
          {runsData?.runs?.length ? (
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Run ID</TableHead>
                  <TableHead>Pipeline</TableHead>
                  <TableHead>Status</TableHead>
                  <TableHead className="text-right">Queries</TableHead>
                  <TableHead className="text-right">Patterns</TableHead>
                  <TableHead className="text-right">Duration</TableHead>
                  <TableHead>Started</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {runsData.runs.map((r: PipelineRun) => (
                  <TableRow key={r.id}>
                    <TableCell className="font-mono text-foreground">{r.run_id}</TableCell>
                    <TableCell className="text-foreground">{r.pipeline_name ?? "-"}</TableCell>
                    <TableCell>
                      <StatusBadge status={r.status} />
                    </TableCell>
                    <TableCell className="text-right">{r.queries_analyzed ?? "-"}</TableCell>
                    <TableCell className="text-right">{r.patterns_found ?? "-"}</TableCell>
                    <TableCell className="text-right">
                      {r.elapsed_sec ? `${r.elapsed_sec.toFixed(1)}s` : "-"}
                    </TableCell>
                    <TableCell className="text-muted-foreground">{new Date(r.started_at).toLocaleString()}</TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          ) : (
            <p className="text-muted-foreground text-sm">No pipeline runs yet.</p>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
