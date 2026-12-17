export const MV_VALIDATE_MESSAGES = [
  "Loading example queries for this metric view group…",
  "Rewriting example queries to MEASURE() on the metric view…",
  "Comparing results with the original queries…",
] as const;

export const MV_FINALIZE_MESSAGES = [
  "Recording finalization and updating workflow state…",
] as const;

export const MV_PROGRESS_DEFAULT_FOOTER =
  "Phases above are illustrative when the server does not stream status.";
