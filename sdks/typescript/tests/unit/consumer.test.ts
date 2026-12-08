import { describe, expect, it } from "vitest";

import { entrySize, laneReadBlockMs, replayEntry, truncateCodePoints } from "../../src/consumer.js";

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

describe("lane read block", () => {
  it("uses the control plane's poll override", () => {
    expect(laneReadBlockMs(100, 5000, null, null)).toBe(100);
  });

  it("keeps the override when the idle window is long", () => {
    // A stale bug clamped against the subscription's block here, so the read blocked 5 s
    // instead of the 100 ms the control plane asked for.
    expect(laneReadBlockMs(100, 5000, 30, 30)).toBe(100);
  });

  it("caps the override by a shorter idle window", () => {
    expect(laneReadBlockMs(100, 5000, 0.05, 30)).toBe(50);
  });

  it("falls back to blockMs without an override", () => {
    expect(laneReadBlockMs(null, 5000, null, null)).toBe(5000);
    expect(laneReadBlockMs(null, 5000, 30, 30)).toBe(5000);
  });

  it("never returns zero while idleTimeout is on", () => {
    expect(laneReadBlockMs(0, 5000, 0.0001, 30)).toBe(1);
  });
});
