import { useCallback, useEffect, useRef, useState } from "react";
import { Loader2 } from "lucide-react";
import { MV_PROGRESS_DEFAULT_FOOTER } from "./mv-progress-constants";

type MvProgressOverlayProps = {
  open: boolean;
  title: string;
  messages: readonly string[];
  intervalMs?: number;
  rotateHints?: boolean;
  footerHint?: string;
};

function RotatingMessages({
  messages,
  intervalMs,
}: {
  messages: readonly string[];
  intervalMs: number;
}) {
  const [idx, setIdx] = useState(0);
  const timerRef = useRef<number | null>(null);

  const clearTimer = useCallback(() => {
    if (timerRef.current !== null) {
      window.clearInterval(timerRef.current);
      timerRef.current = null;
    }
  }, []);

  useEffect(() => {
    if (messages.length <= 1) return;
    timerRef.current = window.setInterval(() => {
      setIdx((i) => (i + 1) % messages.length);
    }, intervalMs);
    return clearTimer;
  }, [messages, intervalMs, clearTimer]);

  return messages[idx] ?? messages[0] ?? "";
}

/**
 * Full-screen overlay with spinner and rotating status hints.
 */
export default function MvProgressOverlay({
  open,
  title,
  messages,
  intervalMs = 2400,
  rotateHints = true,
  footerHint = MV_PROGRESS_DEFAULT_FOOTER,
}: MvProgressOverlayProps) {
  if (!open) return null;

  const shouldRotate = rotateHints && messages.length > 1;

  return (
    <div
      className="fixed inset-0 z-[100] flex items-center justify-center bg-background/80 backdrop-blur-sm"
      role="status"
      aria-busy="true"
      aria-labelledby="mv-progress-title"
      aria-describedby="mv-progress-desc"
    >
      <div className="mx-4 max-w-md rounded-xl border bg-card p-8 shadow-lg text-center">
        <Loader2
          className="mx-auto h-10 w-10 animate-spin text-primary mb-5"
          aria-hidden
        />
        <h2 id="mv-progress-title" className="text-lg font-semibold text-foreground mb-2">
          {title}
        </h2>
        <p
          id="mv-progress-desc"
          className="text-sm text-muted-foreground leading-relaxed min-h-[3rem]"
          aria-live="polite"
        >
          {shouldRotate ? (
            <RotatingMessages
              key={title}
              messages={messages}
              intervalMs={intervalMs}
            />
          ) : (
            messages[0] ?? ""
          )}
        </p>
        <p className="text-xs text-muted-foreground/70 mt-4">{footerHint}</p>
      </div>
    </div>
  );
}
