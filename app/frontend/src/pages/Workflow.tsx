import { useIsAdmin } from "../api/useIsAdmin";
import { useMemo, useState } from "react";
import { useLocation, useNavigate } from "react-router-dom";
import { useMutation, useQuery } from "@tanstack/react-query";
import {
  AlertTriangle,
  CheckCircle,
  XCircle,
  Loader2,
  ChevronRight,
  Edit3,
  Copy,
  Info as InfoIcon,
  type LucideIcon,
} from "lucide-react";
import {
  generateMV,
  createMV,
  validateMV,
  finalizeMV,
  rollbackMV,
  updateDDL,
  updateMaterializationSchedule,
  fetchPatterns,
  fetchMetricViewDetail,
  type CreateWarning,
  type FieldCoverageEntry,
  type FinalizeOverride,
  type MaterializationPlan,
  type TotalsVerdict,
  type ValidationDetail,
  type ValidationResult,
  type ValidationSummary,
} from "@/api/client";
import SqlPreview from "@/components/SqlPreview";
import MvProgressOverlay from "@/components/MvProgressOverlay";
import {
  MV_FINALIZE_MESSAGES,
  MV_PROGRESS_DEFAULT_FOOTER,
  MV_VALIDATE_MESSAGES,
} from "@/components/mv-progress-constants";
import StatusBadge from "@/components/StatusBadge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { cn } from "@/lib/utils";

const STEPS = [
  { key: "review", label: "Review Candidate" },
  { key: "preview", label: "Preview DDL" },
  { key: "create", label: "Create Metric View" },
  { key: "validate", label: "Validate" },
  { key: "finalize", label: "Finalized" },
];

const VALIDATION_BANNER: Record<string, { title: string; hint: string; className: string; icon: LucideIcon; iconClass: string }> = {
  VALIDATED: {
    title: "Validated",
    hint: "Every measure and dimension is proven by a matching example or a totals check.",
    className: "border-primary/40 bg-primary/5",
    icon: CheckCircle,
    iconClass: "text-primary",
  },
  PARTIALLY_VALIDATED: {
    title: "Partially validated",
    hint: "Every measure is proven. Some dimensions are not, so finalizing needs your acknowledgement.",
    className: "border-amber-500/50 bg-amber-500/10",
    icon: AlertTriangle,
    iconClass: "text-amber-600",
  },
  NOT_VALIDATED: {
    title: "Not validated",
    hint: "Not every measure is proven yet. The reason is below.",
    className: "border-muted-foreground/40 bg-muted/40",
    icon: InfoIcon,
    iconClass: "text-muted-foreground",
  },
  VALIDATION_FAILED: {
    title: "Validation failed",
    hint: "A comparison disagreed with the source data. Do not finalize this view as it is.",
    className: "border-destructive/50 bg-destructive/10",
    icon: XCircle,
    iconClass: "text-destructive",
  },
};

function ValidationBanner({ status, summary, message }: { status: string; summary?: ValidationSummary; message?: string }) {
  const config = VALIDATION_BANNER[status] ?? VALIDATION_BANNER.NOT_VALIDATED;
  const Icon = config.icon;
  const counts = Object.entries(summary?.outcomes ?? {}).map(([k, v]) => `${v} ${k}`).join(" · ");
  return (
    <div role="status" className={cn("flex items-start gap-3 rounded-lg border p-4", config.className)}>
      <Icon size={24} className={cn("mt-0.5 shrink-0", config.iconClass)} />
      <div className="space-y-1">
        <p className="font-semibold text-foreground">{config.title}</p>
        <p className="text-sm text-muted-foreground">{config.hint}</p>
        {summary?.reason && <p className="text-sm text-foreground">{summary.reason}</p>}
        <p className="text-xs text-muted-foreground">{counts || "No queries compared"}</p>
        {summary?.scope_derived && (
          <p className="text-xs text-muted-foreground">
            The scope of this view was read from its stored definition.
          </p>
        )}
        {message && <p className="text-sm text-muted-foreground">{message}</p>}
      </div>
    </div>
  );
}

function FieldCoverageTable({ coverage, totals }: { coverage: FieldCoverageEntry[]; totals?: Record<string, TotalsVerdict> }) {
  return (
    <div className="border rounded-lg overflow-hidden">
      <table className="w-full text-sm">
        <thead className="bg-muted/50">
          <tr>
            <th className="text-left px-3 py-2 font-medium text-muted-foreground">Field</th>
            <th className="text-left px-3 py-2 font-medium text-muted-foreground">Kind</th>
            <th className="text-left px-3 py-2 font-medium text-muted-foreground">Proven by</th>
          </tr>
        </thead>
        <tbody>
          {coverage.map((field) => {
            const reason = totals?.[field.name]?.reason;
            return (
              <tr key={`${field.kind}-${field.name}`} className="border-t">
                <td className="px-3 py-2 font-mono text-xs">{field.name}</td>
                <td className="px-3 py-2 text-xs">{field.kind}</td>
                <td className="px-3 py-2 text-xs">
                  {field.proven_by === "example" && field.example != null ? (
                    <span className="text-primary">example #{field.example}</span>
                  ) : field.proven_by === "totals" ? (
                    <span className="text-primary">totals check</span>
                  ) : field.proven_by === "components" ? (
                    <span className="text-primary">its component measures</span>
                  ) : (
                    <span className="text-amber-700" title={reason ?? undefined}>not proven</span>
                  )}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function OutcomeLabel({ outcome }: { outcome: string }) {
  if (outcome === "MATCH") {
    return (
      <div className="flex items-center gap-1">
        <CheckCircle size={14} className="text-primary" />
        <span className="text-xs font-medium">MATCH</span>
      </div>
    );
  }
  if (outcome === "MISMATCH") {
    return (
      <div className="flex items-center gap-1">
        <XCircle size={14} className="text-destructive" />
        <span className="text-xs font-medium">MISMATCH</span>
      </div>
    );
  }
  if (outcome === "ORIGINAL_FAN_OUT") {
    return (
      <span className="inline-flex items-center gap-1 rounded bg-sky-100 px-1.5 py-0.5 text-xs font-medium text-sky-800 dark:bg-sky-900/30 dark:text-sky-300">
        <InfoIcon size={12} />
        Original double counts
      </span>
    );
  }
  const attention = outcome === "STALE_MATERIALIZATION" || outcome === "ERROR";
  return (
    <div className="flex items-center gap-1">
      <AlertTriangle size={14} className={attention ? "text-amber-600" : "text-muted-foreground"} />
      <span className={cn("text-xs font-medium", attention ? "text-amber-700" : "text-muted-foreground")}>{outcome}</span>
    </div>
  );
}

export default function Workflow() {
  const { isAdmin } = useIsAdmin();
  const navigate = useNavigate();
  const location = useLocation();
  const state = location.state as {
    candidateIds?: number[];
    groupId?: string;
    generated?: {
      mvStatusId: number;
      mvName: string;
      ddl: string;
    };
  } | null;

  const [candidateIds] = useState<number[]>(state?.candidateIds || []);
  const [groupId] = useState<string | null>(state?.groupId ?? null);
  const isGroupFlow = !!groupId;
  const [currentIdx, setCurrentIdx] = useState(0);
  const [step, setStep] = useState(state?.generated ? 1 : 0);
  const [mvStatusId, setMvStatusId] = useState<number | null>(state?.generated?.mvStatusId ?? null);
  const [ddl, setDdl] = useState(state?.generated?.ddl ?? "");
  const [mvName, setMvName] = useState(state?.generated?.mvName ?? "");
  const [editing, setEditing] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [ucDescription, setUcDescription] = useState("");
  const [ucTags, setUcTags] = useState<Record<string, string>>({});
  const [validationResult, setValidationResult] = useState<ValidationResult | null>(null);
  const [plan, setPlan] = useState<MaterializationPlan | null>(null);
  const [scheduleDraft, setScheduleDraft] = useState("");
  const [showForce, setShowForce] = useState(false);
  const [forceReason, setForceReason] = useState("");
  const [ackDimensions, setAckDimensions] = useState(false);
  const [createWarnings, setCreateWarnings] = useState<CreateWarning[]>([]);
  const candidateId = candidateIds[currentIdx] ?? null;
  const fullyValidated = validationResult?.status === "VALIDATED";
  const partiallyValidated = validationResult?.status === "PARTIALLY_VALIDATED";

  const { data: patternsData } = useQuery({
    queryKey: ["patterns-for-workflow", candidateIds],
    queryFn: () => fetchPatterns({
      ids: candidateIds.join(","),
      limit: Math.max(candidateIds.length, 1),
    }),
    enabled: candidateIds.length > 0 && !isGroupFlow,
  });

  const candidate = patternsData?.patterns.find((p) => p.id === candidateId);
  const { data: group } = useQuery({
    queryKey: ["workflow-group", groupId],
    queryFn: () => fetchMetricViewDetail(groupId!),
    enabled: !!groupId,
  });

  const genMutation = useMutation({
    mutationFn: () => {
      if (isGroupFlow) {
        return generateMV({ group_id: groupId!, generation_type: "METRIC_VIEW" });
      }
      if (!candidateId) throw new Error("No candidate selected");
      return generateMV({ candidate_id: candidateId, generation_type: "METRIC_VIEW" });
    },
    onSuccess: (res) => {
      setMvStatusId(res.mv_status_id);
      setDdl(res.ddl);
      setMvName(res.mv_name);
      setUcDescription(res.description || "");
      setUcTags(res.uc_tags || {});
      setPlan(res.materialization_plan ?? null);
      setScheduleDraft(res.materialization_plan?.schedule ?? "");
      setStep(1);
      setError(null);
    },
    onError: (e) => setError((e as Error).message),
  });

  const scheduleMutation = useMutation({
    mutationFn: () => updateMaterializationSchedule(mvStatusId!, scheduleDraft),
    onSuccess: (res) => {
      setPlan((p) => (p ? { ...p, schedule: res.schedule, expected_refreshes_per_day: res.expected_refreshes_per_day, schedule_rule: "user_override" } : p));
      setError(null);
    },
    onError: (e) => setError((e as Error).message),
  });

  const createMutation = useMutation({
    mutationFn: () => createMV(mvStatusId!),
    onSuccess: (res) => {
      setCreateWarnings(res.warnings ?? []);
      setStep(2);
      setError(null);
    },
    onError: (e) => setError((e as Error).message),
  });

  const validateMutation = useMutation({
    mutationFn: (fullCompare: boolean) => validateMV(mvStatusId!, fullCompare),
    onSuccess: (res) => {
      setValidationResult(res);
      setAckDimensions(false);
      setStep(3);
      setError(null);
    },
    onError: (e) => setError((e as Error).message),
  });

  const finalizeMutation = useMutation({
    mutationFn: (override?: FinalizeOverride) => finalizeMV(mvStatusId!, override),
    onSuccess: () => {
      setStep(4);
      setShowForce(false);
      setError(null);
    },
    onError: (e) => setError((e as Error).message),
  });

  const rollbackMutation = useMutation({
    mutationFn: () => rollbackMV(mvStatusId!),
    onSuccess: () => {
      setStep(0);
      setMvStatusId(null);
      setDdl("");
      setMvName("");
      setError(null);
    },
    onError: (e) => setError((e as Error).message),
  });

  const handleSaveDDL = async () => {
    if (mvStatusId) {
      try {
        await updateDDL(mvStatusId, ddl);
        setEditing(false);
      } catch (e) {
        setError((e as Error).message ?? "Failed to save DDL");
      }
    }
  };

  const isLoading =
    genMutation.isPending ||
    createMutation.isPending ||
    validateMutation.isPending ||
    finalizeMutation.isPending ||
    rollbackMutation.isPending;

  const mvProgress = useMemo(() => {
    if (validateMutation.isPending) {
      return {
        open: true,
        title: "Validating results",
        messages: MV_VALIDATE_MESSAGES,
        rotateHints: false,
        footerHint:
          "Running validation SQL on the warehouse. Status lines are typical checks only, not streamed progress.",
      };
    }
    if (finalizeMutation.isPending) {
      return {
        open: true,
        title: "Finalizing metric view",
        messages: MV_FINALIZE_MESSAGES,
        rotateHints: false,
        footerHint: MV_PROGRESS_DEFAULT_FOOTER,
      };
    }
    return {
      open: false,
      title: "",
      messages: MV_FINALIZE_MESSAGES,
      rotateHints: false,
      footerHint: MV_PROGRESS_DEFAULT_FOOTER,
    };
  }, [validateMutation.isPending, finalizeMutation.isPending]);

  if (!candidateIds.length && !isGroupFlow) {
    return (
      <Shell>
        <div className="flex flex-col items-center justify-center h-96 text-muted-foreground">
          <p className="text-lg mb-2">No candidates selected</p>
          <p className="text-sm">
            Go to the Pattern Explorer and select candidates to start the workflow.
          </p>
        </div>
      </Shell>
    );
  }

  return (
    <Shell>
      <MvProgressOverlay
        open={mvProgress.open}
        title={mvProgress.title}
        messages={mvProgress.messages}
        rotateHints={mvProgress.rotateHints}
        footerHint={mvProgress.footerHint}
      />
      <h1 className="text-2xl font-bold text-foreground mb-2">MV Workflow</h1>
      <p className="text-sm text-muted-foreground mb-6">
        {isGroupFlow
          ? `Processing grouped candidate ${groupId}`
          : `Processing candidate ${currentIdx + 1} of ${candidateIds.length}`}
      </p>

      {/* Stepper */}
      <div className="flex items-center gap-1 mb-8">
        {STEPS.map((s, i) => (
          <div key={s.key} className="flex items-center gap-1">
            <div
              className={cn(
                "flex items-center gap-2 px-3 py-2 rounded-lg text-sm font-medium transition-colors",
                i === step
                  ? "bg-primary text-primary-foreground"
                  : i < step
                    ? "bg-accent text-accent-foreground"
                    : "bg-muted text-muted-foreground"
              )}
            >
              {i < step ? <CheckCircle size={14} /> : null}
              {s.label}
            </div>
            {i < STEPS.length - 1 && <ChevronRight size={16} className="text-muted-foreground" />}
          </div>
        ))}
      </div>

      {error && (
        <div className="mb-4 p-3 bg-destructive/10 border border-destructive/20 rounded-lg text-sm text-destructive flex items-start gap-2">
          <XCircle size={16} className="mt-0.5 shrink-0" />
          {error}
        </div>
      )}

      {/* Step 0: Review */}
      {step === 0 && ((isGroupFlow && group) || (!isGroupFlow && candidate)) && (
        <Card>
          <CardHeader>
            <CardTitle>Review Candidate</CardTitle>
          </CardHeader>
          <CardContent>
            {isGroupFlow ? (
              <>
                <div className="grid grid-cols-2 lg:grid-cols-4 gap-4 mb-4">
                  <Info label="Patterns merged" value={String(group?.num_patterns_merged ?? 0)} />
                  <Info label="Total queries" value={String(group?.total_frequency ?? 0)} />
                  <Info label="Compute Waste" value={`${Number(group?.total_compute_waste ?? 0).toFixed(0)}s`} />
                  <Info label="Impact Score" value={Number(group?.total_impact ?? 0).toFixed(2)} />
                </div>
                {group?.example_sql && <SqlPreview code={group.example_sql} />}
              </>
            ) : (
              <>
                <div className="grid grid-cols-2 lg:grid-cols-4 gap-4 mb-4">
                  <Info label="Frequency" value={String(candidate?.frequency ?? 0)} />
                  <Info label="Avg Duration" value={`${Number(candidate?.avg_duration_sec ?? 0).toFixed(1)}s`} />
                  <Info label="Compute Waste" value={`${Number(candidate?.compute_waste_sec ?? 0).toFixed(0)}s`} />
                  <Info label="Impact Score" value={Number(candidate?.impact_score ?? 0).toFixed(2)} />
                </div>
                {candidate?.example_sql && <SqlPreview code={candidate.example_sql} />}
              </>
            )}

            <div className="flex gap-3 mt-6">
              <Button
                onClick={() => genMutation.mutate()}
                disabled={isLoading}
              >
                {genMutation.isPending && <Loader2 size={14} className="animate-spin" />}
                {genMutation.isPending ? "Generating…" : "Generate Metric View YAML"}
              </Button>
              {!isGroupFlow && (
                <Button
                  variant="outline"
                  onClick={() => {
                    if (currentIdx < candidateIds.length - 1) setCurrentIdx(currentIdx + 1);
                  }}
                >
                  Skip
                </Button>
              )}
            </div>
          </CardContent>
        </Card>
      )}

      {/* Step 1: Preview DDL */}
      {step === 1 && (
        <Card>
          <CardHeader>
            <div className="flex items-center justify-between">
              <CardTitle>Preview DDL - {mvName}</CardTitle>
              <Button
                variant="ghost"
                size="sm"
                onClick={() => setEditing(!editing)}
                className="text-primary hover:underline"
              >
                <Edit3 size={14} />
                {editing ? "Preview" : "Edit"}
              </Button>
            </div>
          </CardHeader>
          <CardContent>
            {editing ? (
              <>
                {!isAdmin && (
                  <p className="mb-2 text-xs text-muted-foreground">
                    Literal values are masked. Expressions are read-only for non-admins: only display names,
                    comments, synonyms and formats are saved.
                  </p>
                )}
                <textarea
                  value={ddl}
                  onChange={(e) => setDdl(e.target.value)}
                  rows={16}
                  className="w-full font-mono text-sm bg-background border rounded-md px-3 py-2 focus:ring-2 focus:ring-ring focus:border-primary outline-none"
                />
              </>
            ) : (
              <SqlPreview code={ddl} maxHeight="400px" />
            )}

            {plan && (
              <div className="mt-6 rounded-lg border bg-muted/30 p-4">
                <h4 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground mb-3">
                  Materialization plan
                </h4>
                {!plan.eligible ? (
                  <p className="text-sm text-muted-foreground">
                    No materialization: {plan.eligibility_reason}
                  </p>
                ) : (
                  <div className="space-y-3">
                    <div className="flex flex-wrap items-end gap-3">
                      <label className="flex flex-col gap-1 text-xs text-muted-foreground">
                        Refresh schedule
                        <input
                          value={scheduleDraft}
                          onChange={(e) => setScheduleDraft(e.target.value)}
                          className="w-[420px] font-mono text-sm bg-background border rounded-md px-3 py-1.5 focus:ring-2 focus:ring-ring outline-none"
                        />
                      </label>
                      <Button
                        variant="outline"
                        size="sm"
                        onClick={() => scheduleMutation.mutate()}
                        disabled={scheduleMutation.isPending || !scheduleDraft || scheduleDraft === plan.schedule}
                      >
                        {scheduleMutation.isPending ? "Saving…" : "Save schedule"}
                      </Button>
                      <span className="text-xs text-muted-foreground">
                        ~{plan.expected_refreshes_per_day} refresh(es) per day · rule {plan.schedule_rule ?? "n/a"} · {plan.reads_per_day.toFixed(1)} reads/day
                      </span>
                    </div>
                    <div>
                      <span className="text-xs text-muted-foreground">Materialized grains</span>
                      <ul className="mt-1 space-y-1 text-sm">
                        {plan.grains.map((g, i) => (
                          <li key={i} className="font-mono text-xs">
                            grain_{i + 1}: dims [{g.dimensions.join(", ") || "none"}] · measures [{g.measures.join(", ")}]
                          </li>
                        ))}
                      </ul>
                    </div>
                    {plan.rationale.length > 0 && (
                      <ul className="list-disc pl-5 text-sm text-muted-foreground space-y-1">
                        {plan.rationale.map((line, i) => (
                          <li key={i}>{line}</li>
                        ))}
                      </ul>
                    )}
                  </div>
                )}
              </div>
            )}

            {(ucDescription || Object.keys(ucTags).length > 0) && (
              <div className="mt-6 rounded-lg border bg-muted/30 p-4">
                <h4 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground mb-3">
                  UC Catalog Metadata (published on create)
                </h4>
                {ucDescription && (
                  <div className="mb-3">
                    <span className="text-xs text-muted-foreground">Comment</span>
                    <p className="text-sm text-foreground mt-0.5">{ucDescription}</p>
                  </div>
                )}
                {Object.keys(ucTags).length > 0 && (
                  <div>
                    <span className="text-xs text-muted-foreground">Tags</span>
                    <div className="flex flex-wrap gap-2 mt-1">
                      {Object.entries(ucTags).map(([k, v]) => (
                        <span
                          key={k}
                          className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-xs font-mono bg-accent text-accent-foreground border"
                        >
                          {k}={v}
                        </span>
                      ))}
                    </div>
                  </div>
                )}
              </div>
            )}

            <div className="flex gap-3 mt-6">
              <Button
                variant="default"
                onClick={async () => {
                  if (editing) await handleSaveDDL();
                  createMutation.mutate();
                }}
                disabled={isLoading}
              >
                {createMutation.isPending && <Loader2 size={14} className="animate-spin" />}
                {createMutation.isPending ? "Creating…" : "Create Metric View"}
              </Button>
              <Button variant="outline" onClick={() => setStep(0)}>
                Back
              </Button>
              <Button
                variant="destructive"
                onClick={() => rollbackMutation.mutate()}
              >
                Reject
              </Button>
            </div>
          </CardContent>
        </Card>
      )}

      {/* Step 2: Created - Run Validation */}
      {step === 2 && (
        <Card>
          <CardHeader>
            <CardTitle>Metric View Created - {mvName}</CardTitle>
          </CardHeader>
          <CardContent>
            <div className="flex items-center gap-2 mb-4 text-sm text-muted-foreground">
              <CheckCircle size={16} className="text-primary" />
              <span>Metric view created successfully. Run validation to check query rewrite and result correctness.</span>
            </div>
            {createWarnings.map((w) => (
              <div key={w.code + w.principal} role="alert" className="mb-4 flex items-start gap-2 rounded-lg border border-amber-500/50 bg-amber-500/10 p-3 text-sm text-amber-800 dark:text-amber-300">
                <AlertTriangle size={16} className="mt-0.5 shrink-0" />
                <span>{w.message}</span>
              </div>
            ))}

            <div className="flex gap-3">
              <Button
                onClick={() => validateMutation.mutate(false)}
                disabled={isLoading}
              >
                {validateMutation.isPending && <Loader2 size={14} className="animate-spin" />}
                {validateMutation.isPending ? "Validating…" : "Validate Rewrite"}
              </Button>
              <Button
                variant="outline"
                onClick={() => {
                  setStep(3);
                  setValidationResult(null);
                }}
              >
                Skip Validation
              </Button>
              <Button
                variant="destructive"
                onClick={() => rollbackMutation.mutate()}
              >
                Reject
              </Button>
            </div>
          </CardContent>
        </Card>
      )}

      {/* Step 3: Validation Results - Finalize Gate */}
      {step === 3 && (
        <Card>
          <CardHeader>
            <CardTitle>Validation Results - {mvName}</CardTitle>
          </CardHeader>
          <CardContent>
            {validationResult ? (
              <div className="space-y-4">
                <ValidationBanner
                  status={validationResult.status}
                  summary={validationResult.summary}
                  message={validationResult.message}
                />

                {validationResult.details?.some((d) => d.outcome === "NOT_COMPARABLE_TOO_LARGE") && (
                  <div className="flex flex-wrap items-center gap-3 rounded-lg border p-3 text-sm">
                    <span>Too large to compare automatically.</span>
                    <Button
                      variant="outline"
                      size="sm"
                      onClick={() => validateMutation.mutate(true)}
                      disabled={isLoading || validateMutation.isPending}
                    >
                      {validateMutation.isPending && <Loader2 size={14} className="animate-spin" />}
                      Run full check
                    </Button>
                    <span className="text-xs text-muted-foreground">Runs one comparison query on the SQL warehouse.</span>
                  </div>
                )}

                {validationResult.summary?.field_coverage && validationResult.summary.field_coverage.length > 0 && (
                  <FieldCoverageTable
                    coverage={validationResult.summary.field_coverage}
                    totals={validationResult.summary.totals_check}
                  />
                )}

                {validationResult.details && validationResult.details.length > 0 && (
                  <div className="border rounded-lg overflow-hidden">
                    <table className="w-full text-sm">
                      <thead className="bg-muted/50">
                        <tr>
                          <th className="text-left px-3 py-2 font-medium text-muted-foreground">#</th>
                          <th className="text-left px-3 py-2 font-medium text-muted-foreground">Original query</th>
                          <th className="text-left px-3 py-2 font-medium text-muted-foreground">Outcome</th>
                          <th className="text-left px-3 py-2 font-medium text-muted-foreground">Served by</th>
                          <th className="text-left px-3 py-2 font-medium text-muted-foreground">Rewritten query</th>
                        </tr>
                      </thead>
                      <tbody>
                        {validationResult.details.map((d: ValidationDetail, i) => (
                          <tr key={i} className="border-t align-top">
                            <td className="px-3 py-2 text-xs text-muted-foreground">{i + 1}</td>
                            <td className="px-3 py-2 font-mono text-xs max-w-[260px]">
                              <div className="truncate" title={d.original_sql}>{d.original_sql}</div>
                            </td>
                            <td className="px-3 py-2">
                              <OutcomeLabel outcome={d.outcome} />
                              {d.reason && <p className="text-xs text-muted-foreground mt-1">{d.reason}</p>}
                              {d.note && <p className="text-xs text-muted-foreground mt-1">{d.note}</p>}
                              {d.scope_reason && <p className="text-xs text-muted-foreground mt-1">{d.scope_reason}</p>}
                              {d.join_hint && <p className="text-xs text-muted-foreground mt-1">{d.join_hint}</p>}
                              {d.sample_diff && d.sample_diff.length > 0 && (
                                <pre className="mt-1 text-[11px] bg-muted/40 rounded p-1 max-h-24 overflow-auto">
                                  {JSON.stringify(d.sample_diff.slice(0, 3), null, 2)}
                                </pre>
                              )}
                            </td>
                            <td className="px-3 py-2 text-xs">{d.served_by ?? "-"}</td>
                            <td className="px-3 py-2">
                              {d.rewritten_sql ? (
                                <div className="flex items-start gap-2">
                                  <div className="space-y-1">
                                    {d.outcome === "ORIGINAL_FAN_OUT" && (
                                      <p className="text-xs text-muted-foreground">Corrected query, on the metric view:</p>
                                    )}
                                    <pre className="font-mono text-[11px] max-w-[320px] max-h-24 overflow-auto whitespace-pre-wrap">{d.rewritten_sql}</pre>
                                  </div>
                                  <Button
                                    variant="ghost"
                                    size="sm"
                                    title="Copy rewritten query"
                                    onClick={() => navigator.clipboard?.writeText(d.rewritten_sql ?? "")}
                                  >
                                    <Copy size={14} />
                                  </Button>
                                </div>
                              ) : (
                                <span className="text-xs text-muted-foreground">Not rewritten</span>
                              )}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                )}
              </div>
            ) : (
              <p className="text-sm text-muted-foreground">Validation was skipped. You can still finalize if you trust the generated metric view.</p>
            )}

            {partiallyValidated && (
              <div className="mt-6 rounded-lg border border-amber-500/50 bg-amber-500/5 p-4 space-y-3">
                <p className="text-sm font-medium text-foreground">
                  These dimensions are not proven by a matching example:
                </p>
                <ul className="list-disc pl-5 space-y-0.5">
                  {(validationResult?.summary?.unvalidated_dimensions ?? []).map((name) => (
                    <li key={name} className="font-mono text-xs text-foreground">{name}</li>
                  ))}
                </ul>
                <label className="flex items-start gap-2 text-sm text-foreground">
                  <input
                    type="checkbox"
                    className="mt-1"
                    checked={ackDimensions}
                    onChange={(e) => setAckDimensions(e.target.checked)}
                  />
                  <span>
                    Finalize with these dimensions unvalidated. The acknowledgement is recorded in the activity log.
                  </span>
                </label>
              </div>
            )}

            {showForce && !fullyValidated && !partiallyValidated && (
              <div className="mt-6 rounded-lg border border-destructive/40 p-4 space-y-3">
                <p className="text-sm text-foreground">
                  Validation has not passed. Finalizing anyway is recorded in the activity log with your reason.
                </p>
                <textarea
                  value={forceReason}
                  onChange={(e) => setForceReason(e.target.value)}
                  rows={3}
                  placeholder="Why is it safe to finalize without a passing validation?"
                  className="w-full text-sm bg-background border rounded-md px-3 py-2 focus:ring-2 focus:ring-ring outline-none"
                />
                <div className="flex gap-3">
                  <Button
                    variant="destructive"
                    disabled={!isAdmin || !forceReason.trim() || finalizeMutation.isPending}
                    onClick={() => finalizeMutation.mutate({ force: true, reason: forceReason.trim() })}
                  >
                    Finalize without validation
                  </Button>
                  <Button variant="outline" onClick={() => setShowForce(false)}>
                    Cancel
                  </Button>
                </div>
              </div>
            )}

            <div className="flex gap-3 mt-6">
              <Button
                onClick={() => {
                  if (fullyValidated) {
                    finalizeMutation.mutate(undefined);
                  } else if (partiallyValidated) {
                    finalizeMutation.mutate({ acknowledge_unvalidated_dimensions: true });
                  } else {
                    setShowForce(true);
                  }
                }}
                disabled={isLoading || (partiallyValidated && !ackDimensions)}
              >
                {finalizeMutation.isPending && <Loader2 size={14} className="animate-spin" />}
                {finalizeMutation.isPending ? "Finalizing…" : "Finalize"}
              </Button>
              <Button
                variant="destructive"
                onClick={() => rollbackMutation.mutate()}
              >
                Reject & Rollback
              </Button>
            </div>
          </CardContent>
        </Card>
      )}

      {/* Step 4: Finalized */}
      {step === 4 && (
        <Card>
          <CardContent className="p-12 text-center">
            <CheckCircle size={48} className="mx-auto text-primary mb-4" />
            <h2 className="text-xl font-bold text-foreground mb-2">MV Finalized</h2>
            <p className="text-muted-foreground mb-1">{mvName} is now active and serving queries.</p>
            <StatusBadge status="FINALIZED" />

            {(ucDescription || Object.keys(ucTags).length > 0) && (
              <div className="mt-6 mx-auto max-w-md rounded-lg border bg-muted/30 p-4 text-left">
                <h4 className="text-xs font-semibold uppercase tracking-wide text-muted-foreground mb-2">
                  Published to Unity Catalog
                </h4>
                {ucDescription && (
                  <p className="text-sm text-foreground mb-2">{ucDescription}</p>
                )}
                {Object.keys(ucTags).length > 0 && (
                  <div className="flex flex-wrap gap-1.5">
                    {Object.entries(ucTags).map(([k, v]) => (
                      <span
                        key={k}
                        className="inline-flex items-center gap-1 px-2 py-0.5 rounded text-xs font-mono bg-accent text-accent-foreground border"
                      >
                        {k}={v}
                      </span>
                    ))}
                  </div>
                )}
              </div>
            )}

            {currentIdx < candidateIds.length - 1 && (
              <Button
                className="mt-6"
                onClick={() => {
                  setCurrentIdx(currentIdx + 1);
                  setStep(0);
                  setMvStatusId(null);
                  setDdl("");
                  setMvName("");
                  setError(null);
                  setValidationResult(null);
                }}
              >
                Next Candidate ({currentIdx + 2} of {candidateIds.length})
              </Button>
            )}
            <div className="mt-4">
              <Button
                variant="outline"
                onClick={() => navigate("/impact")}
              >
                View Measured Impact
              </Button>
            </div>
          </CardContent>
        </Card>
      )}
    </Shell>
  );
}

function Shell({ children }: { children: React.ReactNode }) {
  return <div className="p-6 lg:p-8 max-w-5xl mx-auto">{children}</div>;
}

function Info({ label, value }: { label: string; value: string }) {
  return (
    <div className="bg-muted rounded-lg p-3">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="text-sm font-semibold text-foreground mt-0.5">{value}</div>
    </div>
  );
}
