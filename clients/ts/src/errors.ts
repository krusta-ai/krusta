import type { ErrorCode } from "./types.js";

// A `Record` keyed by `ErrorCode`: a code added to the API fails to compile until it is listed.
const CODES: Readonly<Record<ErrorCode, true>> = {
  invalid_input: true,
  not_found: true,
  route_not_found: true,
  conflict: true,
  unauthorized: true,
  timeout: true,
  cancelled: true,
  rate_limited: true,
  policy_denied: true,
  budget_exceeded: true,
  mock_failed: true,
  model: true,
  tool: true,
  backend: true,
  unsupported: true,
  internal: true,
  unknown: true,
};

const KNOWN_CODES: ReadonlySet<string> = new Set(Object.keys(CODES));

const CODE_BY_STATUS: Readonly<Record<number, ErrorCode>> = {
  400: "invalid_input",
  401: "unauthorized",
  402: "budget_exceeded",
  403: "unauthorized",
  404: "not_found",
  409: "conflict",
  429: "rate_limited",
  499: "cancelled",
  500: "internal",
  501: "unsupported",
  502: "backend",
  504: "timeout",
};

/**
 * Error thrown by every client method.
 *
 * `code` and `message` come from the server's `{"error": ErrorBody}` body. When the body
 * is missing or not in that shape, `code` is derived from the HTTP status. Codes this
 * client does not know (added by a newer server) are reported as `unknown`.
 * `status` is the HTTP status, or `0` when there was no HTTP error response (for example
 * an event stream that dropped and could not be resumed).
 */
export class KrustaError extends Error {
  /** Stable error code. */
  readonly code: ErrorCode;
  /** HTTP status, `0` when the failure did not come from an HTTP error response. */
  readonly status: number;

  /** Builds an error; normally only the client does this. */
  constructor(code: ErrorCode, message: string, status: number, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "KrustaError";
    this.code = code;
    this.status = status;
  }

  /** Maps an error response (status and parsed or raw body) to a `KrustaError`. */
  static fromResponse(status: number, statusText: string, body: unknown): KrustaError {
    const error =
      typeof body === "object" && body !== null && "error" in body
        ? (body as { error: unknown }).error
        : undefined;
    if (typeof error === "object" && error !== null) {
      const { code, message } = error as { code?: unknown; message?: unknown };
      if (typeof code === "string") {
        return new KrustaError(
          KNOWN_CODES.has(code) ? (code as ErrorCode) : "unknown",
          typeof message === "string" ? message : statusText,
          status,
        );
      }
    }
    const fallback = CODE_BY_STATUS[status] ?? (status >= 500 ? "internal" : "unknown");
    const text = typeof body === "string" && body.trim() !== "" ? body.trim() : statusText;
    return new KrustaError(fallback, text || `HTTP ${status}`, status);
  }

  /** Reads the body of a non-2xx response and maps it. */
  static async fromFetchResponse(response: Response): Promise<KrustaError> {
    let body: unknown;
    try {
      const text = await response.text();
      try {
        body = JSON.parse(text);
      } catch {
        body = text;
      }
    } catch {
      body = undefined;
    }
    return KrustaError.fromResponse(response.status, response.statusText, body);
  }
}
