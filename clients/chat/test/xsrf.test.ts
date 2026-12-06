import { afterEach, describe, expect, it, vi } from "vitest";
import { xsrfFetch } from "../src/index.js";

function recorder() {
  const requests: Request[] = [];
  const fetch = async (input: RequestInfo | URL, init?: RequestInit) => {
    requests.push(new Request(input, init));
    return new Response("{}");
  };
  return { fetch, requests };
}

describe("xsrfFetch", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("sends the decoded cookie token on state-changing requests", async () => {
    const { fetch, requests } = recorder();
    const wrapped = xsrfFetch({ fetch, origin: "http://app.test", cookies: () => "a=1; XSRF-TOKEN=ab%3Dcd; b=2" });
    await wrapped("http://app.test/krusta/v1/agents/a/runs", { method: "POST", body: "{}" });
    await wrapped("http://app.test/krusta/v1/runs/r");
    expect(requests[0]?.headers.get("X-XSRF-TOKEN")).toBe("ab=cd");
    expect(await requests[0]?.text()).toBe("{}");
    expect(requests[1]?.headers.has("X-XSRF-TOKEN")).toBe(false);
  });

  it("supports other cookie and header names, and sends nothing without the cookie", async () => {
    const { fetch, requests } = recorder();
    await xsrfFetch({ fetch, origin: "http://app.test", cookies: () => "csrf=t", cookieName: "csrf", headerName: "X-CSRF" })("http://app.test/x", { method: "POST" });
    await xsrfFetch({ fetch, origin: "http://app.test", cookies: () => "" })("http://app.test/x", { method: "POST" });
    expect(requests[0]?.headers.get("X-CSRF")).toBe("t");
    expect(requests[1]?.headers.has("X-XSRF-TOKEN")).toBe(false);
  });

  it("never sends the token to another origin", async () => {
    vi.stubGlobal("location", { origin: "http://app.test" });
    const { fetch, requests } = recorder();
    const wrapped = xsrfFetch({ fetch, cookies: () => "XSRF-TOKEN=secret" });
    await wrapped("http://evil.test/x", { method: "POST" });
    await wrapped("http://app.test/x", { method: "POST" });
    expect(requests[0]?.headers.has("X-XSRF-TOKEN")).toBe(false);
    expect(requests[1]?.headers.get("X-XSRF-TOKEN")).toBe("secret");
  });

  it("resolves relative URLs against the page's origin", async () => {
    vi.stubGlobal("location", { origin: "http://app.test" });
    const { fetch, requests } = recorder();
    await xsrfFetch({ fetch, cookies: () => "XSRF-TOKEN=t" })("/krusta/v1/agents/a/runs", { method: "POST" });
    expect(requests[0]?.url).toBe("http://app.test/krusta/v1/agents/a/runs");
    expect(requests[0]?.headers.get("X-XSRF-TOKEN")).toBe("t");
  });

  it("sends no token when the origin is unknown", async () => {
    const { fetch, requests } = recorder();
    await xsrfFetch({ fetch, cookies: () => "XSRF-TOKEN=t" })("http://any.test/x", { method: "POST" });
    expect(requests[0]?.headers.has("X-XSRF-TOKEN")).toBe(false);
  });
});
