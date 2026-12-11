import { describe, expect, it } from "bun:test";
import { requestQuotaScopes, requestSource } from "./quota.ts";

describe("request quota source identity", () => {
  it("ignores spoofable forwarding headers unless the proxy is trusted", () => {
    const request = new Request("https://zorya.example/api/runs", {
      headers: {
        authorization: "Bearer stable-key",
        "x-forwarded-for": "203.0.113.9",
      },
    });
    expect(requestSource(request, false)).toBe("direct");
    expect(requestSource(request, true)).toBe("proxy:203.0.113.9");
  });

  it("never attributes pre-authenticated requests to a URL-selected tenant", () => {
    const victim = new Request("https://zorya.example/ns/victim/api/runs");
    const ordinary = new Request("https://zorya.example/api/runs");
    expect(requestQuotaScopes(victim, false)).toEqual({
      minute: "direct",
      day: "direct",
    });
    expect(requestQuotaScopes(ordinary, false)).toEqual({
      minute: "direct",
      day: "direct",
    });
  });
});
