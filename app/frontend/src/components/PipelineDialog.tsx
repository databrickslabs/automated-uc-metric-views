import { useEffect, useMemo, useRef, useState } from "react";
import { Loader2 } from "lucide-react";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import ConfigGroupCard from "@/components/ConfigGroupCard";
import {
  ADVANCED_CONFIG_GROUPS,
  PRIMARY_CONFIG_GROUPS,
  SCHEDULE_PRESETS,
  cronToEnglish,
  groupsForKeys,
} from "@/pages/discoveryFields";
import type { DiscoveryPipelineInput } from "@/api/client";

const PIPELINE_PRESETS = SCHEDULE_PRESETS.filter((p) => p.cron !== "manual");

export interface PipelineDialogValue {
  name: string;
  settings: Record<string, string>;
  schedule_cron: string;
  paused: boolean;
}

/** Create or edit a discovery pipeline: its name, its copy of the discovery settings, and its schedule. */
export default function PipelineDialog({
  open,
  onOpenChange,
  mode,
  initial,
  settingKeys,
  nameLocked = false,
  saving,
  error,
  onSave,
}: {
  open: boolean;
  onOpenChange: (open: boolean) => void;
  mode: "create" | "edit";
  initial: PipelineDialogValue;
  settingKeys: string[];
  nameLocked?: boolean;
  saving: boolean;
  error: string | null;
  onSave: (value: DiscoveryPipelineInput & { name: string }) => void;
}) {
  const [name, setName] = useState(initial.name);
  const [settings, setSettings] = useState<Record<string, string>>(initial.settings);
  const [cron, setCron] = useState(initial.schedule_cron);
  const [paused, setPaused] = useState(initial.paused);

  // The form starts from `initial` each time the dialog opens, not on every render of the page behind it.
  const wasOpen = useRef(false);
  /* eslint-disable react-hooks/set-state-in-effect */
  useEffect(() => {
    if (open && !wasOpen.current) {
      setName(initial.name);
      setSettings(initial.settings);
      setCron(initial.schedule_cron);
      setPaused(initial.paused);
    }
    wasOpen.current = open;
  }, [open, initial]);
  /* eslint-enable react-hooks/set-state-in-effect */

  const groups = useMemo(
    () => groupsForKeys([...PRIMARY_CONFIG_GROUPS, ...ADVANCED_CONFIG_GROUPS], settingKeys),
    [settingKeys],
  );
  const isPreset = PIPELINE_PRESETS.some((p) => p.cron === cron);

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogContent>
        <DialogHeader>
          <DialogTitle>{mode === "create" ? "Create a discovery pipeline" : `Edit ${initial.name}`}</DialogTitle>
          <DialogDescription>
            {mode === "create"
              ? "The pipeline starts from the current Settings. It runs on its own job, with its own schedule."
              : "These values are the pipeline's own copy of the discovery settings."}
          </DialogDescription>
        </DialogHeader>

        <label className="block">
          <span className="text-sm font-medium text-foreground">Name</span>
          <input
            type="text"
            value={name}
            disabled={nameLocked}
            onChange={(e) => setName(e.target.value)}
            placeholder="sales"
            className="mt-1 block w-full bg-background border rounded-md px-3 py-2 text-sm focus:ring-2 focus:ring-ring outline-none disabled:opacity-60"
          />
        </label>

        <div>
          <span className="text-sm font-medium text-foreground">Schedule (UTC)</span>
          <div className="grid grid-cols-2 sm:grid-cols-3 gap-2 mt-1">
            {PIPELINE_PRESETS.map((p) => (
              <button
                key={p.cron}
                type="button"
                onClick={() => setCron(p.cron)}
                className={`text-left px-3 py-2 rounded-lg border text-sm ${
                  cron === p.cron ? "border-primary bg-accent ring-1 ring-primary" : "bg-background hover:bg-muted"
                }`}
              >
                {p.label}
              </button>
            ))}
          </div>
          <input
            type="text"
            value={cron}
            onChange={(e) => setCron(e.target.value)}
            className="mt-2 block w-full bg-background border rounded-md px-3 py-2 text-sm font-mono focus:ring-2 focus:ring-ring outline-none"
          />
          <p className="text-xs text-muted-foreground mt-1">
            {isPreset ? cronToEnglish(cron) : `Quartz cron (sec min hour day-of-month month day-of-week): ${cronToEnglish(cron)}`}
          </p>
          <label className="mt-2 flex items-center gap-2 text-sm text-foreground">
            <input type="checkbox" checked={paused} onChange={(e) => setPaused(e.target.checked)} />
            Paused (runs only with Run now)
          </label>
        </div>

        <div className="space-y-4">
          {groups.map((group) => (
            <ConfigGroupCard
              key={group.title}
              group={group}
              values={settings}
              onChange={(key, value) => setSettings((prev) => ({ ...prev, [key]: value }))}
            />
          ))}
        </div>

        {error ? <p className="text-sm text-destructive">{error}</p> : null}

        <DialogFooter>
          <Button variant="outline" onClick={() => onOpenChange(false)} disabled={saving}>
            Cancel
          </Button>
          <Button
            onClick={() => onSave({ name: name.trim(), settings, schedule_cron: cron.trim(), paused })}
            disabled={saving || !name.trim() || !cron.trim()}
          >
            {saving ? <Loader2 size={14} className="animate-spin" /> : null}
            {mode === "create" ? "Create pipeline" : "Save"}
          </Button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
