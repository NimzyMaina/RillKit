/** W3C trace context (`traceparent`) parsing and formatting. */
import { randomBytes } from "node:crypto";

export const TRACEPARENT_FIELD = "traceparent";

const TRACEPARENT = /^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?$/;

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
