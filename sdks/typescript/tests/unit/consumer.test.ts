import { describe, expect, it } from "vitest";

import { entrySize, replayEntry, truncateCodePoints } from "../../src/consumer.js";

describe("data-plane helpers", () => {
  it("counts entry bytes as UTF-8", () => {
    expect(entrySize({ a: "é" })).toBe(3);
  });

  it("cuts x-error by Unicode code points", () => {
    const cut = truncateCodePoints("😀".repeat(1001));
    expect(Array.from(cut)).toHaveLength(1000);
    expect(cut.length).toBe(2000);
  });

  it("drops every x- field when replaying", () => {
    expect(replayEntry({ data: "{}", "x-error": "boom", traceparent: "x" })).toEqual({
      data: "{}",
      traceparent: "x",
    });
  });
});
