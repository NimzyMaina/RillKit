/** W3C trace context (`traceparent`) parsing, formatting and propagation. */
import { AsyncLocalStorage } from "node:async_hooks";
import { randomBytes } from "node:crypto";

import type { Message } from "./message.js";
import type { Middleware, PublishCommand } from "./middleware.js";

export const TRACEPARENT_FIELD = "traceparent";

const TRACEPARENT = /^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?$/;
const storage = new AsyncLocalStorage<SpanContext>();

export interface SpanContext {
  traceId: string;
  spanId: string;
  flags: string;
}

export function newTraceId(): string {
  return randomBytes(16).toString("hex");
}

export function newSpanId(): string {
  return randomBytes(8).toString("hex");
}

/**
 * The span a `traceparent` header names, or `null` if it is missing or invalid.
 *
 * Strict, as W3C asks: lowercase hex only, no surrounding whitespace, and version `00` with
 * nothing after the flags. A later version may append `-...` fields.
 */
export function parseTraceparent(value: string | null | undefined): SpanContext | null {
  if (!value) {
    return null;
  }
  const match = TRACEPARENT.exec(value);
  if (match === null) {
    return null;
  }
  const [, version, traceId, spanId, flags, rest] = match;
  if (!version || !traceId || !spanId || !flags) {
    return null;
  }
  if (version === "ff" || (version === "00" && rest !== undefined)) {
    return null;
  }
  if (traceId === "0".repeat(32) || spanId === "0".repeat(16)) {
    return null;
  }
  return { traceId, spanId, flags };
}

export function formatTraceparent(span: SpanContext): string {
  return `00-${span.traceId}-${span.spanId}-${span.flags}`;
}

export function newSpan(traceId = newTraceId(), flags = "01"): SpanContext {
  return { traceId, spanId: newSpanId(), flags };
}

export function childSpan(parent: SpanContext): SpanContext {
  return { traceId: parent.traceId, spanId: newSpanId(), flags: parent.flags };
}

/** The span active for the current async call, if any. */
export function currentSpan(): SpanContext | undefined {
  return storage.getStore();
}

/** The `traceparent` of the active span: the message being handled, or `withTraceparent`. */
export function currentTraceparent(): string | null {
  const span = storage.getStore();
  return span === undefined ? null : formatTraceparent(span);
}

/**
 * Make `traceparent` (for example from an incoming HTTP request) the parent of everything
 * published inside `fn`. Missing or invalid input starts a new trace.
 */
export function withTraceparent<T>(traceparent: string | null | undefined, fn: () => T): T {
  const parent = parseTraceparent(traceparent);
  const span = parent === null ? newSpan() : childSpan(parent);
  return storage.run(span, fn);
}

/**
 * Propagate W3C `traceparent` through consumed and published messages.
 *
 * `originate: false` means a publish outside any trace carries no `traceparent`. With the
 * default `true`, it starts a new trace.
 */
export class TraceContext implements Middleware {
  constructor(private readonly originate = true) {}

  async consumeScope(next: () => Promise<void>, message: Message): Promise<void> {
    const parent = parseTraceparent(
      typeof message.raw[TRACEPARENT_FIELD] === "string" ? message.raw[TRACEPARENT_FIELD] : null,
    );
    const span = parent === null ? newSpan() : childSpan(parent);
    message.traceparent = formatTraceparent(span);
    await storage.run(span, next);
  }

  publishScope<T>(
    next: (cmd: PublishCommand<T>) => Promise<string>,
    cmd: PublishCommand<T>,
  ): string | Promise<string> {
    if (cmd.headers[TRACEPARENT_FIELD] === undefined) {
      const span = storage.getStore();
      if (span !== undefined) {
        cmd.headers[TRACEPARENT_FIELD] = formatTraceparent(childSpan(span));
      } else if (this.originate) {
        cmd.headers[TRACEPARENT_FIELD] = formatTraceparent(newSpan());
      }
    }
    return next(cmd);
  }
}
