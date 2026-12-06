/**
 * Same-origin session auth for Laravel-style apps: a `fetch` that sends the CSRF token.
 *
 * @module
 */

/** Options of {@link xsrfFetch}. */
export interface XsrfFetchOptions {
  /** Cookie that holds the token; defaults to `XSRF-TOKEN`. */
  cookieName?: string;
  /** Header the token is sent in; defaults to `X-XSRF-TOKEN`. */
  headerName?: string;
  /** Reads the page's cookies; defaults to `document.cookie`. */
  cookies?: () => string;
  /** The `fetch` to wrap; defaults to the global one. */
  fetch?: typeof globalThis.fetch;
}

const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);

/** The decoded value of cookie `name` in a `document.cookie` string. */
function readCookie(cookies: string, name: string): string | undefined {
  for (const pair of cookies.split(";")) {
    const separator = pair.indexOf("=");
    if (separator !== -1 && pair.slice(0, separator).trim() === name) {
      const value = pair.slice(separator + 1).trim();
      try {
        return decodeURIComponent(value);
      } catch {
        return value;
      }
    }
  }
  return undefined;
}

/**
 * Wraps `fetch` so that state-changing requests carry the CSRF token the app keeps in a
 * cookie, as Laravel expects from same-origin calls authenticated by the session cookie
 * (without it a `POST` answers 419). Requests to other origins never get the token.
 *
 * ```ts
 * import { createKrustaClient } from "@krusta/client";
 * import { xsrfFetch } from "@krusta/chat";
 *
 * const client = createKrustaClient({ baseUrl: "/krusta", fetch: xsrfFetch() });
 * ```
 */
export function xsrfFetch(options: XsrfFetchOptions = {}): typeof globalThis.fetch {
  const cookieName = options.cookieName ?? "XSRF-TOKEN";
  const headerName = options.headerName ?? "X-XSRF-TOKEN";
  const cookies = options.cookies ?? (() => globalThis.document?.cookie ?? "");
  const inner = options.fetch ?? ((input: RequestInfo | URL, init?: RequestInit) => globalThis.fetch(input, init));
  return (input, init) => {
    const request = new Request(input, init);
    const origin = globalThis.location?.origin;
    const sameOrigin = origin === undefined || new URL(request.url).origin === origin;
    const token = readCookie(cookies(), cookieName);
    if (SAFE_METHODS.has(request.method) || !sameOrigin || token === undefined) return inner(request);
    const headers = new Headers(request.headers);
    headers.set(headerName, token);
    return inner(new Request(request, { headers }));
  };
}
