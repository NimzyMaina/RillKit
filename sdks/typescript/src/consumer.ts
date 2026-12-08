/** The data-plane rules every RillKit SDK must copy (spec/data-plane.md). */
import { Buffer } from "node:buffer";

export const DLQ_ERROR_LIMIT = 1000;
export const TRACE_TTL_SECONDS = 3600;
export const TRACE_MAX_RECORDS = 1000;

export type Fields = Record<string, string>;

/** The size of a stream entry in bytes: its field names and values, UTF-8 encoded. */
export function entrySize(fields: Readonly<Fields>): number {
  let size = 0;
  for (const [key, value] of Object.entries(fields)) {
    size += Buffer.byteLength(key, "utf8") + Buffer.byteLength(value, "utf8");
  }
  return size;
}

/** The consumer name of lane `index`: `consumer` itself, then `<consumer>-1`, ... */
export function laneConsumerName(consumer: string, index: number): string {
  return index === 0 ? consumer : `${consumer}-${index}`;
}

/**
 * How long a pending message must be idle before it is claimed and retried:
 * `claimIdleMs * backoff ** (timesDelivered - 1)`, capped at `maxBackoffMs`.
 */
export function retryWaitMs(
  claimIdleMs: number,
  backoff: number,
  maxBackoffMs: number,
  timesDelivered: number,
): number {
  const wait = claimIdleMs * backoff ** Math.max(timesDelivered - 1, 0);
  return Math.min(wait, maxBackoffMs);
}

/** Whether a message delivered `deliveries` times has no retries left (`null`: unlimited). */
export function retriesExhausted(maxRetries: number | null, deliveries: number): boolean {
  return maxRetries !== null && deliveries > maxRetries;
}

/** How long a message waited between being published and its handler starting, in milliseconds. */
export function queueWaitMs(publishedMs: number, startedMs: number): number {
  return Math.max(0, startedMs - publishedMs);
}

/** Whether an idle subscription should stop now. `remainingS` is null when `idleTimeout` is off. */
export function idleExpired(remainingS: number | null, inFlight: number): boolean {
  return remainingS !== null && remainingS <= 0 && inFlight === 0;
}

/**
 * The `BLOCK` for one read while `idleTimeout` is on: never 0 (which blocks forever in Redis),
 * and never past the remaining idle time, or the full timeout while another lane has work.
 */
export function idleReadBlockMs(remainingS: number, blockMs: number, idleTimeoutS: number): number {
  const capS = remainingS > 0 ? remainingS : idleTimeoutS;
  return Math.max(1, Math.min(blockMs, Math.trunc(capS * 1000)));
}

/** Cut text to `limit` Unicode code points, not UTF-16 units or bytes. */
export function truncateCodePoints(text: string, limit = DLQ_ERROR_LIMIT): string {
  return Array.from(text).slice(0, limit).join("");
}

/** The DLQ entry for a message: its own fields plus the `x-` context fields. */
export function deadLetterEntry(
  fields: Readonly<Fields>,
  msgId: string,
  stream: string,
  group: string,
  error: string,
  deliveries: number,
): Fields {
  return {
    ...fields,
    "x-original-id": msgId,
    "x-stream": stream,
    "x-group": group,
    "x-error": truncateCodePoints(error),
    "x-deliveries": String(deliveries),
  };
}

/** The entry a DLQ entry is replayed as: every field except the `x-` ones. */
export function replayEntry(fields: Readonly<Fields>): Fields {
  return Object.fromEntries(Object.entries(fields).filter(([key]) => !key.startsWith("x-")));
}
