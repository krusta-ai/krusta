import { Link } from "@tanstack/react-router";
import { AlertTriangle } from "lucide-react";
import { ApiError } from "@/api/client";
import type { RunStatus, SpanStatus } from "@/api/types";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";

/** An error box. Points to Settings when the server wants a token. */
export function ErrorNotice({ error }: { error: unknown }) {
  const message = error instanceof Error ? error.message : String(error);
  const unauthorized = error instanceof ApiError && error.status === 401;
  return (
    <div role="alert" className="flex items-start gap-3 rounded-xl border border-error/35 bg-error/10 px-4 py-3">
      <AlertTriangle className="mt-0.5 size-4 shrink-0 text-error" aria-hidden />
      <div className="flex flex-col gap-1">
        <strong className="font-medium">
          {unauthorized ? "The server needs an access token." : "Something went wrong."}
        </strong>
        <span className="text-muted-foreground">{message}</span>
        {unauthorized && (
          <Link to="/settings" className="text-ember-soft hover:text-[#ffb380]">
            Set the token in Settings
          </Link>
        )}
      </div>
    </div>
  );
}

/** Pretty-printed JSON in a code block. */
export function Json({ value, className }: { value: unknown; className?: string }) {
  const text = typeof value === "string" ? value : JSON.stringify(value, null, 2);
  return (
    <pre
      className={cn(
        "max-h-90 overflow-auto rounded-lg border border-border bg-background px-3 py-2.5 font-mono text-xs leading-relaxed break-words whitespace-pre-wrap text-soft",
        className,
      )}
    >
      {text}
    </pre>
  );
}

/** Run statuses of a run that is not producing events (live runs have their own badge). */
type IdleRunStatus = Exclude<RunStatus, "running">;

const RUN_TONE = {
  pending: "muted",
  suspended: "warn",
  completed: "ok",
  failed: "error",
  cancelled: "muted",
} as const satisfies Record<IdleRunStatus, string>;

/** Badge for the status of a run that is not live. */
export function RunBadge({ status }: { status: IdleRunStatus }) {
  return (
    <Badge tone={RUN_TONE[status]} dot>
      {status}
    </Badge>
  );
}

/** Badge for a span status. */
export function SpanBadge({ status }: { status: SpanStatus }) {
  const tone = status.type === "error" ? "error" : status.type === "ok" ? "ok" : "muted";
  return (
    <Badge tone={tone} dot>
      {status.type}
    </Badge>
  );
}
