import { Badge } from "@/components/ui/badge";
import { statusVariant } from "@/lib/utils";

interface StatusBadgeProps {
  status: string;
}

export default function StatusBadge({ status }: StatusBadgeProps) {
  return (
    <Badge variant={statusVariant(status)}>
      {status}
    </Badge>
  );
}
