import type { RunStatus } from "@/api/types";
import { RunBadge } from "@/components/common";
import { Badge } from "@/components/ui/badge";

/** The run is still producing events. */
export function isLive(status: RunStatus | "streaming"): status is "streaming" | "running" {
  return status === "streaming" || status === "running";
}

/** Run status badge; a live run uses the brand color, as in the playground design. */
export function StatusBadge({ status }: { status: RunStatus | "streaming" }) {
  if (isLive(status))
    return (
      <Badge tone="brand" dot live>
        {status}
      </Badge>
    );
  return <RunBadge status={status} />;
}
