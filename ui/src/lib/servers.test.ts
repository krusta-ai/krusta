import { describe, expect, it } from "vitest";
import { apiPath, chooseServer, DEFAULT_CONFIG, linkServer, parseConfig, serverHost, serverKey, tokenKey } from "./servers";

describe("parseConfig", () => {
  it("reads the meta values", () => {
    expect(parseConfig("/tools/studio", "https://a.example.com/v1  https://b.example.com/v1")).toEqual({
      basePath: "/tools/studio",
      apiUrls: ["https://a.example.com/v1", "https://b.example.com/v1"],
    });
    expect(parseConfig("/", "/v1")).toEqual({ basePath: "/", apiUrls: ["/v1"] });
  });

  it("falls back to the defaults without tags", () => {
    expect(parseConfig(null, null)).toEqual(DEFAULT_CONFIG);
    expect(parseConfig("", " ")).toEqual(DEFAULT_CONFIG);
    expect(parseConfig("relative", undefined)).toEqual(DEFAULT_CONFIG);
  });
});

describe("chooseServer", () => {
  const urls = ["https://a.example.com/v1", "https://b.example.com/v1"];

  it("keeps a stored choice the server still offers", () => {
    expect(chooseServer(urls, "https://b.example.com/v1")).toBe("https://b.example.com/v1");
  });

  it("uses the default otherwise", () => {
    expect(chooseServer(urls, null)).toBe("https://a.example.com/v1");
    expect(chooseServer(urls, "https://evil.example.com/v1")).toBe("https://a.example.com/v1");
    expect(chooseServer([], null)).toBe("/v1");
  });
});

describe("apiPath", () => {
  it("joins without doubling slashes", () => {
    expect(apiPath("/v1", "/agents")).toBe("/v1/agents");
    expect(apiPath("https://a.example.com/v1/", "/health")).toBe("https://a.example.com/v1/health");
  });
});

describe("serverHost", () => {
  it("names the host", () => {
    expect(serverHost("/v1", "studio.example.com")).toBe("studio.example.com");
    expect(serverHost("https://a.example.com:8443/v1", "studio.example.com")).toBe("a.example.com:8443");
  });
});

describe("tokenKey", () => {
  it("keeps the same-origin key and separates the others", () => {
    expect(tokenKey("/v1")).toBe("krusta.studio.token");
    expect(tokenKey("https://a.example.com/v1")).toBe("krusta.studio.token@https://a.example.com/v1");
    expect(tokenKey("https://a.example.com/v1")).not.toBe(tokenKey("https://b.example.com/v1"));
  });
});

describe("serverKey", () => {
  it("keys per server", () => {
    expect(serverKey("krusta.studio.lastAgent", "/v1")).toBe("krusta.studio.lastAgent");
    expect(serverKey("krusta.studio.lastAgent", "https://a.example.com/v1")).toBe(
      "krusta.studio.lastAgent@https://a.example.com/v1",
    );
  });
});

describe("linkServer", () => {
  const urls = ["https://a.example.com/v1", "https://b.example.com/v1"];

  it("is the server the link names, if offered", () => {
    expect(linkServer(urls, "https://b.example.com/v1")).toBe("https://b.example.com/v1");
  });

  it("is the default without a server, whatever was picked before", () => {
    expect(linkServer(urls, null)).toBe("https://a.example.com/v1");
  });

  it("is none for a server the Studio does not offer", () => {
    expect(linkServer(urls, "https://evil.example.com/v1")).toBeNull();
    expect(linkServer(urls, "https://b.example.com/v1/")).toBeNull();
  });
});
