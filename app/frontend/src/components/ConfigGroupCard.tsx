import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import type { ConfigGroup } from "@/pages/discoveryFields";

export default function ConfigGroupCard({
  group,
  values,
  onChange,
}: {
  group: ConfigGroup;
  values: Record<string, string>;
  onChange: (key: string, value: string) => void;
}) {
  return (
    <Card>
      <CardHeader>
        <CardTitle>{group.title}</CardTitle>
        <p className="text-sm text-muted-foreground">{group.description}</p>
      </CardHeader>
      <CardContent>
        <div className="grid grid-cols-1 sm:grid-cols-2 gap-4">
          {group.keys.map((field) => (
            <label key={field.key} className="block">
              <span className="text-sm font-medium text-foreground">{field.label}</span>
              {field.hint ? <p className="text-xs text-muted-foreground mt-0.5">{field.hint}</p> : null}
              <input
                type={field.type}
                value={values[field.key] ?? ""}
                onChange={(e) => onChange(field.key, e.target.value)}
                className="mt-1 block w-full bg-background border rounded-md px-3 py-2 text-sm focus:ring-2 focus:ring-ring outline-none"
              />
            </label>
          ))}
        </div>
      </CardContent>
    </Card>
  );
}
