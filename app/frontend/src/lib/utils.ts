import { type ClassValue, clsx } from "clsx";
import { twMerge } from "tailwind-merge";

export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs));
}

export function formatDuration(seconds: number): string {
  if (seconds < 60) return `${Math.round(seconds)}s`;
  if (seconds < 3600) return `${Math.round(seconds / 60)}m`;
  return `${(seconds / 3600).toFixed(1)}h`;
}

export function formatNumber(n: number): string {
  if (n >= 1_000_000) return `${(n / 1_000_000).toFixed(1)}M`;
  if (n >= 1_000) return `${(n / 1_000).toFixed(1)}K`;
  return n.toLocaleString();
}

export type BadgeVariant = "default" | "secondary" | "destructive" | "outline" | "success" | "warning" | "info";

export function statusVariant(status: string): BadgeVariant {
  const s = status.toUpperCase();
  if (["FINALIZED", "COMPLETED", "CREATED", "SUCCESS", "PASSED", "VALIDATED"].includes(s)) return "success";
  if (["RUNNING", "CREATING", "REFRESHING", "VALIDATING", "IN_PROGRESS"].includes(s)) return "info";
  if (["PREVIEWING", "SUGGESTED", "CANDIDATE", "PENDING", "PARTIALLY_VALIDATED"].includes(s)) return "warning";
  if (["FAILED", "REJECTED", "ERROR", "VALIDATION_FAILED"].includes(s)) return "destructive";
  return "secondary";
}
