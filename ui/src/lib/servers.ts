// The Studio's settings, handed over by the server in `<meta>` tags (crates/krusta-studio
// writes them into `index.html`; the Content-Security-Policy forbids inline scripts), and
// the choice among the servers it may call.

/** Where the Studio is served and which API URLs it may call. */
export interface StudioConfig {
  /** Base path of the client-side router: `/studio`, `/tools/studio` or `/`. */
  basePath: string;
  /** API URLs (`https://host/v1`, or `/v1` for the Studio's own origin), the default first. */
  apiUrls: string[];
}

/** The settings of `pnpm dev` and of a page without the tags: `/studio`, own origin. */
export const DEFAULT_CONFIG: StudioConfig = { basePath: "/studio", apiUrls: ["/v1"] };

/** Reads the settings from the values of the two `<meta>` tags, falling back to the defaults. */
export function parseConfig(basePath: string | null | undefined, apiUrls: string | null | undefined): StudioConfig {
  const base = basePath?.trim();
  const urls = (apiUrls ?? "").split(/\s+/).filter((url) => url !== "");
  return {
    basePath: base?.startsWith("/") ? base : DEFAULT_CONFIG.basePath,
    apiUrls: urls.length > 0 ? urls : DEFAULT_CONFIG.apiUrls,
  };
}

/** The server to call: the stored choice while the server still offers it, else the default. */
export function chooseServer(apiUrls: readonly string[], stored: string | null): string {
  if (stored !== null && apiUrls.includes(stored)) return stored;
  return apiUrls[0] ?? DEFAULT_CONFIG.apiUrls[0] ?? "/v1";
}

/** Joins an API URL and a path such as `/agents`. */
export function apiPath(apiUrl: string, path: string): string {
  return `${apiUrl.replace(/\/+$/, "")}${path}`;
}

/**
 * The host a server lives on, for labels: the Studio's own host for a same-origin URL
 * (`/v1`), else the URL's host.
 */
export function serverHost(apiUrl: string, ownHost: string): string {
  if (apiUrl.startsWith("/")) return ownHost;
  try {
    return new URL(apiUrl).host;
  } catch {
    return apiUrl;
  }
}

/**
 * Local-storage key of a per-server value: the Studio's own origin keeps the plain key it
 * always had; every other server gets its own, so values never cross servers.
 */
export function serverKey(key: string, apiUrl: string): string {
  return apiUrl.startsWith("/") ? key : `${key}@${apiUrl}`;
}

/** Local-storage key of a server's access token. */
export function tokenKey(apiUrl: string): string {
  return serverKey("krusta.studio.token", apiUrl);
}

/**
 * The server a `?token=` link is for: the default without `?server=`, the named server
 * when the Studio offers it, and `null` (drop the token) when it does not. Never the
 * server last picked in this browser, so a link's token cannot reach a server it was not
 * issued for.
 */
export function linkServer(apiUrls: readonly string[], serverParam: string | null): string | null {
  if (serverParam === null) return chooseServer(apiUrls, null);
  return apiUrls.includes(serverParam) ? serverParam : null;
}
