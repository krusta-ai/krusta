import { Link } from "@tanstack/react-router";
import type { RunStatus, SpanStatus } from "../api/types";
import { ApiError } from "../api/client";

/** An error box. Points to Settings when the server wants a token. */
export function ErrorNotice({ error }: { error: unknown }) {
  const message = error instanceof Error ? error.message : String(error);
  const unauthorized = error instanceof ApiError && error.status === 401;
  return (
    <div className="notice notice-error" role="alert">
      <strong>{unauthorized ? "The server needs an access token." : "Something went wrong."}</strong>
      <span>{message}</span>
      {unauthorized && (
        <Link to="/settings" className="link">
          Set the token in Settings
        </Link>
      )}
    </div>
  );
}

/** Pretty-printed JSON. */
export function Json({ value }: { value: unknown }) {
  const text = typeof value === "string" ? value : JSON.stringify(value, null, 2);
  return <pre className="json">{text}</pre>;
}

const RUN_TONE: Record<RunStatus | "streaming", string> = {
  streaming: "live",
  pending: "muted",
  running: "live",
  suspended: "warn",
  completed: "ok",
  failed: "error",
  cancelled: "muted",
};

/** Badge for a run status. */
export function RunBadge({ status }: { status: RunStatus | "streaming" }) {
  return <span className={`badge badge-${RUN_TONE[status]}`}>{status}</span>;
}

/** Badge for a span status. */
export function SpanBadge({ status }: { status: SpanStatus }) {
  const tone = status.type === "error" ? "error" : status.type === "ok" ? "ok" : "muted";
  return <span className={`badge badge-${tone}`}>{status.type}</span>;
}
