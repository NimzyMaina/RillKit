import { describe, expect, it } from "vitest";
import type { RedisLike } from "../../src/clients.js";
import {
  currentTraceparent,
  formatTraceparent,
  Message,
  parseTraceparent,
  Stream,
  TraceContext,
  withTraceparent,
} from "../../src/index.js";
import type { PublishCommand } from "../../src/middleware.js";

const TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_SPAN = "00f067aa0ba902b7";
const PARENT = `00-${TRACE_ID}-${PARENT_SPAN}-01`;

describe("TraceContext", () => {
  it("keeps the trace id, opens a child span and propagates through async calls", async () => {
    const first = await withTraceparent(PARENT, async () => {
      const before = currentTraceparent();
      await Promise.resolve();
      expect(currentTraceparent()).toBe(before);
      return before;
    });
    const span = parseTraceparent(first);
    expect(span).not.toBeNull();
    expect(span?.traceId).toBe(TRACE_ID);
    expect(span?.spanId).not.toBe(PARENT_SPAN);
    expect(first).not.toBe(PARENT);
    expect(currentTraceparent()).toBeNull();
  });

  it("starts a new trace for an invalid or missing parent", async () => {
    const first = await withTraceparent("not-a-traceparent", async () => currentTraceparent());
    const span = parseTraceparent(first);
    expect(span).not.toBeNull();
    expect(span?.traceId).not.toBe(TRACE_ID);
  });

  it("parses the entry traceparent and gives the handler a child span", async () => {
    const stream = new Stream("orders", { group: "billing" });
    const message = new Message(
      "1-0",
      stream,
      { data: "{}", traceparent: PARENT },
      1,
      "worker",
      {} as unknown as RedisLike,
      "orders",
    );
    const middleware = new TraceContext();
    let inside: string | null = null;
    await middleware.consumeScope(async () => {
      inside = currentTraceparent();
    }, message);
    expect(message.traceparent).toBe(inside);
    const span = parseTraceparent(inside);
    expect(span?.traceId).toBe(TRACE_ID);
    expect(span?.spanId).not.toBe(PARENT_SPAN);
  });

  it("adds a child traceparent to a publish inside a trace and originates outside", async () => {
    const middleware = new TraceContext();
    const command: PublishCommand = {
      stream: new Stream("events"),
      body: { ok: true },
      maxlen: undefined,
      approximate: true,
      headers: {},
    };
    await middleware.publishScope(async () => "1-0", command);
    const originated = parseTraceparent(command.headers.traceparent);
    expect(originated).not.toBeNull();

    const outside: PublishCommand = {
      ...command,
      headers: {},
    };
    await middleware.publishScope(async () => "1-0", outside);
    const first = parseTraceparent(outside.headers.traceparent);
    expect(first).not.toBeNull();

    if (originated === null) {
      throw new Error("the traceparent middleware did not originate a span");
    }
    const inside = await withTraceparent(formatTraceparent(originated), async () => {
      const nested: PublishCommand = { ...command, headers: {} };
      await middleware.publishScope(async () => "1-0", nested);
      return parseTraceparent(nested.headers.traceparent);
    });
    expect(inside?.traceId).toBe(originated?.traceId);
    expect(inside?.spanId).not.toBe(originated?.spanId);
  });

  it("does not originate when configured off", async () => {
    const middleware = new TraceContext(false);
    const command: PublishCommand = {
      stream: new Stream("events"),
      body: {},
      maxlen: undefined,
      approximate: true,
      headers: {},
    };
    await middleware.publishScope(async () => "1-0", command);
    expect(command.headers.traceparent).toBeUndefined();
  });
});
