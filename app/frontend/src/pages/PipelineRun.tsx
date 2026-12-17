import { useParams, Link } from "react-router-dom";
import { useQuery } from "@tanstack/react-query";
import {
  CheckCircle2,
  Loader2,
  XCircle,
  Circle,
  ArrowLeft,
  Search,
  BarChart3,
  ExternalLink,
} from "lucide-react";
import { fetchPipelineSteps, isSafeHttpUrl, type PipelineStep, type PipelineRunSummary } from "@/api/client";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";

function elapsed(start: string | null, end: string | null): string {
  if (!start) return "";
  const s = new Date(start).getTime();
  const e = end ? new Date(end).getTime() : Date.now();
  const sec = (e - s) / 1000;
  if (sec < 1) return "<1s";
  if (sec < 60) return `${sec.toFixed(1)}s`;
  return `${Math.floor(sec / 60)}m ${Math.round(sec % 60)}s`;
}

function StepIcon({ status }: { status: string }) {
  if (status === "COMPLETED") return <CheckCircle2 size={20} className="text-primary" />;
  if (status === "RUNNING") return <Loader2 size={20} className="text-primary animate-spin" />;
  if (status === "FAILED") return <XCircle size={20} className="text-destructive" />;
  return <Circle size={20} className="text-muted-foreground" />;
}

export default function PipelineRun() {
  const { runId } = useParams<{ runId: string }>();

  const { data, isLoading } = useQuery({
    queryKey: ["pipeline-steps", runId],
    queryFn: () => fetchPipelineSteps(runId!),
    refetchInterval: (query: { state: { data?: { run?: PipelineRunSummary | null } } }) => {
      const r = query.state.data?.run;
      if (!r) return 2000;
      return r.status === "RUNNING" ? 2000 : false;
    },
    enabled: !!runId,
  });

  const steps: PipelineStep[] = data?.steps ?? [];
  const run: PipelineRunSummary | null = data?.run ?? null;
  const runPageUrl: string | null = isSafeHttpUrl(data?.run_page_url) ? data.run_page_url : null;
  const isRunning = run?.status === "RUNNING";
  const isCompleted = run?.status === "COMPLETED";
  const isFailed = run?.status === "FAILED";

  return (
    <div className="p-6 lg:p-8 max-w-3xl mx-auto">
      <Link
        to="/"
        className="inline-flex items-center gap-1.5 text-sm text-muted-foreground hover:text-foreground mb-6"
      >
        <ArrowLeft size={14} /> Back to Dashboard
      </Link>

      <div className="flex items-center justify-between mb-8">
        <div>
          <h1 className="text-2xl font-bold text-foreground">Pipeline Run</h1>
          <p className="text-sm text-muted-foreground mt-1">
            <span className="font-mono">{runId}</span>
            {run?.pipeline_name ? <span> · pipeline {run.pipeline_name}</span> : null}
          </p>
        </div>
        <div className="flex items-center gap-3">
          {runPageUrl && (
            <a
              href={runPageUrl}
              target="_blank"
              rel="noopener noreferrer"
              className="inline-flex items-center gap-1.5 px-3 py-1 text-xs font-medium text-muted-foreground bg-muted rounded-full hover:bg-accent transition-colors"
            >
              <ExternalLink size={12} /> View in Databricks
            </a>
          )}
          {run && (
            <Badge
              variant={
                isRunning ? "info" : isCompleted ? "success" : isFailed ? "destructive" : "secondary"
              }
            >
              {run.status}
            </Badge>
          )}
        </div>
      </div>

      {isLoading && steps.length === 0 && (
        <div className="flex items-center justify-center h-48 text-muted-foreground text-sm">
          <Loader2 size={20} className="animate-spin mr-2" /> Loading pipeline status...
        </div>
      )}

      {/* Waiting for job to start - run exists but no steps yet */}
      {!isLoading && isRunning && steps.length === 0 && (
        <div className="flex items-center gap-3 mb-6 bg-accent border rounded-xl px-5 py-4">
          <Loader2 size={20} className="text-primary animate-spin shrink-0" />
          <div>
            <p className="text-sm font-medium text-foreground">Waiting for Databricks Job to start...</p>
            <p className="text-xs text-muted-foreground mt-0.5">
              Serverless compute is provisioning. Steps will appear here as the notebook executes.
            </p>
          </div>
        </div>
      )}

      {/* Step Timeline */}
      {steps.length > 0 && (
        <div className="relative">
          {steps.map((step, i) => {
            const isLast = i === steps.length - 1;
            return (
              <div key={step.id} className="flex gap-4 pb-6 relative">
                {/* Vertical line */}
                {!isLast && (
                  <div className="absolute left-[9px] top-[28px] bottom-0 w-[2px] bg-muted" />
                )}

                {/* Icon */}
                <div className="shrink-0 z-10 bg-background">
                  <StepIcon status={step.status} />
                </div>

                {/* Content */}
                <div className="flex-1 min-w-0">
                  <div className="flex items-center gap-2">
                    <span className="font-semibold text-sm text-foreground">{step.label}</span>
                    <span className="text-xs text-muted-foreground">
                      {elapsed(step.started_at, step.completed_at)}
                    </span>
                  </div>
                  {step.detail && (
                    <p
                      className={cn(
                        "text-sm mt-0.5",
                        step.status === "FAILED" ? "text-destructive" : "text-muted-foreground"
                      )}
                    >
                      {step.detail}
                    </p>
                  )}
                </div>
              </div>
            );
          })}

          {/* Pending placeholder while running */}
          {isRunning && (
            <div className="flex gap-4 pb-6">
              <div className="shrink-0">
                <Circle size={20} className="text-muted" />
              </div>
              <div className="flex-1">
                <span className="text-sm text-muted-foreground italic">Next step...</span>
              </div>
            </div>
          )}
        </div>
      )}

      {/* Summary Card */}
      {(isCompleted || isFailed) && run && (
        <Card
          className={cn(
            "mt-4",
            isCompleted ? "bg-accent border" : "bg-destructive/10 border-destructive/20"
          )}
        >
          <CardContent className="p-5">
            <h3
              className={cn(
                "font-semibold text-sm mb-3",
                isCompleted ? "text-foreground" : "text-destructive"
              )}
            >
              {isCompleted ? "Discovery Complete" : "Discovery Failed"}
            </h3>
            {isCompleted && (
              <div className="grid grid-cols-3 gap-4 mb-4">
                <div>
                  <p className="text-2xl font-bold text-foreground">{run.queries_analyzed ?? 0}</p>
                  <p className="text-xs text-muted-foreground">Queries analyzed</p>
                </div>
                <div>
                  <p className="text-2xl font-bold text-foreground">{run.patterns_found ?? 0}</p>
                  <p className="text-xs text-muted-foreground">Patterns found</p>
                </div>
                <div>
                  <p className="text-2xl font-bold text-foreground">
                    {run.elapsed_sec != null ? `${run.elapsed_sec.toFixed(1)}s` : "-"}
                  </p>
                  <p className="text-xs text-muted-foreground">Total time</p>
                </div>
              </div>
            )}
            <div className="flex gap-3">
              {isCompleted && run.patterns_found && run.patterns_found > 0 && (
                <Button asChild>
                  <Link to="/explorer">
                    <Search size={16} /> View Patterns
                  </Link>
                </Button>
              )}
              <Button variant="outline" asChild>
                <Link to="/">
                  <BarChart3 size={16} /> Dashboard
                </Link>
              </Button>
            </div>
          </CardContent>
        </Card>
      )}
    </div>
  );
}
