/** The consumer loop and the data-plane rules every RillKit SDK must copy (spec/data-plane.md). */
import { Buffer } from "node:buffer";
import { hostname } from "node:os";
import { performance } from "node:perf_hooks";

import { AckPolicy } from "./ack.js";
import type { Broker } from "./broker.js";
import {
  duplicateClient,
  moveToDlq,
  parseClaimReply,
  parsePendingReply,
  parseRangeReply,
  parseReadGroupReply,
  type RedisLike,
  type StreamEntry,
} from "./clients.js";
import type { Desired } from "./control/directives.js";
import { AckMessage, DecodeError, NackMessage, RejectMessage } from "./exceptions.js";
import type { Logger } from "./logger.js";
import { captureLogger } from "./logs.js";
import { Message } from "./message.js";
import type { Middleware } from "./middleware.js";
import type { Stream, StreamLike } from "./stream.js";
import { parseTraceparent } from "./tracing.js";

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

/**
 * The `BLOCK` for one read: the control plane's poll override when it set one, else the
 * subscription's `blockMs`, capped by the remaining idle window when `idleTimeout` is on.
 */
export function laneReadBlockMs(
  desiredBlockMs: number | null,
  blockMs: number,
  remainingS: number | null,
  idleTimeoutS: number | null,
): number {
  const block = desiredBlockMs ?? blockMs;
  if (idleTimeoutS === null) {
    return block;
  }
  return idleReadBlockMs(remainingS ?? idleTimeoutS, block, idleTimeoutS);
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

export type HandlerContext<T> = {
  message: Message<T>;
  signal: AbortSignal;
  broker: Broker;
  log: Logger;
};

export type Handler<T = unknown> = (
  body: T,
  context: HandlerContext<T>,
) => unknown | Promise<unknown>;

export interface SubscribeOptions {
  group?: string;
  ackPolicy?: AckPolicy;
  maxRetries?: number | null;
  claimIdleMs?: number;
  backoff?: number;
  maxBackoffMs?: number;
  blockMs?: number;
  count?: number;
  middlewares?: Middleware[];
  consumer?: string;
  heartbeat?: boolean;
  heartbeatTtl?: number;
  groupStartId?: string;
  concurrency?: number;
  idleTimeout?: number | null;
  publishReturnTo?: StreamLike | StreamLike[];
}

interface Lane {
  index: number;
  consumer: string;
  client: RedisLike;
  promise: Promise<void>;
}

const RETRY_BACKOFF_MS = 5000;

function errorText(error: unknown): string {
  if (error instanceof Error) {
    return error.message || error.name;
  }
  return error === undefined || error === null ? "" : String(error);
}

function isNoGroup(error: unknown): boolean {
  return String(error).includes("NOGROUP");
}

/** Runs the consumer lanes for one stream and group. */
export class Subscriber<T = unknown> {
  readonly broker: Broker;
  readonly stream: Stream<T>;
  readonly group: string;
  readonly handler: Handler<T>;
  readonly consumer: string;
  readonly concurrency: number;
  readonly ackPolicy: AckPolicy;
  readonly maxRetries: number | null;
  readonly claimIdleMs: number;
  readonly backoff: number;
  readonly maxBackoffMs: number;
  readonly blockMs: number;
  readonly count: number;
  readonly heartbeat: boolean;
  readonly heartbeatTtl: number;
  readonly groupStartId: string;
  readonly idleTimeout: number | null;

  processed = 0;
  inFlight = 0;
  succeededTotal = 0;
  failedTotal = 0;
  deadLetteredTotal = 0;
  bytesTotal = 0;
  attemptsTotal = 0;
  waitMsTotal = 0;
  workMsTotal = 0;

  private readonly ownMiddlewares: Middleware[];
  private readonly publishReturnTo: StreamLike[];
  private readonly stopController = new AbortController();
  private readonly stoppedPromise: Promise<void>;
  private resolveStopped!: () => void;
  private readonly lanes = new Map<number, Lane>();
  private readonly lastBeat = new Map<string, number>();
  private lastActivity = performance.now();
  private target = 0;
  private started = false;
  private stopped = false;

  constructor(
    broker: Broker,
    stream: Stream<T>,
    handler: Handler<T>,
    options: SubscribeOptions = {},
  ) {
    if (!stream.group) {
      throw new Error(`stream ${JSON.stringify(stream.name)} needs a group to be consumed`);
    }
    this.broker = broker;
    this.stream = stream;
    this.group = stream.group;
    this.handler = handler;
    this.consumer = options.consumer ?? `${this.group}-${hostname()}-${process.pid}`;
    this.ackPolicy = options.ackPolicy ?? AckPolicy.NACK_ON_ERROR;
    this.maxRetries = options.maxRetries === undefined ? 3 : options.maxRetries;
    this.claimIdleMs = options.claimIdleMs ?? 60_000;
    this.backoff = options.backoff ?? 1;
    this.maxBackoffMs = options.maxBackoffMs ?? 15 * 60_000;
    this.blockMs = options.blockMs ?? 5000;
    this.count = options.count ?? 10;
    this.heartbeat = options.heartbeat ?? true;
    this.heartbeatTtl = options.heartbeatTtl ?? 60;
    this.groupStartId = options.groupStartId ?? "0";
    this.concurrency = options.concurrency ?? 1;
    this.idleTimeout = options.idleTimeout ?? null;
    this.ownMiddlewares = [...(options.middlewares ?? [])];
    this.publishReturnTo =
      options.publishReturnTo === undefined
        ? []
        : Array.isArray(options.publishReturnTo)
          ? options.publishReturnTo
          : [options.publishReturnTo];
    this.stoppedPromise = new Promise((resolve) => {
      this.resolveStopped = resolve;
    });

    if (!Object.values(AckPolicy).includes(this.ackPolicy)) {
      throw new Error(`unknown ack policy ${JSON.stringify(this.ackPolicy)}`);
    }
    if (!Number.isInteger(this.concurrency) || this.concurrency < 1) {
      throw new Error("concurrency must be an integer of at least 1");
    }
    if (!Number.isInteger(this.blockMs) || this.blockMs < 1) {
      throw new Error("blockMs must be an integer of at least 1");
    }
    if (
      this.idleTimeout !== null &&
      (!Number.isFinite(this.idleTimeout) || this.idleTimeout <= 0)
    ) {
      throw new Error("idleTimeout must be a positive number or null");
    }
    if (!Number.isInteger(this.claimIdleMs) || this.claimIdleMs < 0) {
      throw new Error("claimIdleMs must be a non-negative integer");
    }
    if (!Number.isFinite(this.backoff) || this.backoff <= 0) {
      throw new Error("backoff must be a positive number");
    }
    if (!Number.isFinite(this.maxBackoffMs) || this.maxBackoffMs <= 0) {
      throw new Error("maxBackoffMs must be a positive number");
    }
    if (!Number.isInteger(this.count) || this.count < 1) {
      throw new Error("count must be an integer of at least 1");
    }
    if (!Number.isInteger(this.heartbeatTtl) || this.heartbeatTtl < 1) {
      throw new Error("heartbeatTtl must be an integer of at least 1");
    }
    if (this.maxRetries !== null && (!Number.isInteger(this.maxRetries) || this.maxRetries < 0)) {
      throw new Error("maxRetries must be a non-negative integer or null");
    }
  }

  get signal(): AbortSignal {
    return this.stopController.signal;
  }

  get streamKey(): string {
    return this.broker.keys.stream(this.stream);
  }

  get dlqKey(): string {
    return this.broker.keys.dlq(this.stream);
  }

  get middleware(): Middleware[] {
    return [...this.broker.middleware, ...this.ownMiddlewares];
  }

  get laneCount(): number {
    return this.lanes.size;
  }

  isAlive(): boolean {
    return !this.stopped;
  }

  desired(): Desired {
    return (
      this.broker.control?.desired(this) ?? {
        state: "RUNNING",
        concurrency: null,
        blockMs: null,
        batchSize: null,
      }
    );
  }

  laneConsumer(index: number): string {
    return laneConsumerName(this.consumer, index);
  }

  heartbeatKey(consumer: string): string {
    return this.broker.keys.heartbeat(this.stream, this.group, consumer);
  }

  registryKey(): string {
    return this.broker.keys.consumers(this.stream, this.group);
  }

  async setup(): Promise<void> {
    try {
      await this.broker.client.xGroupCreate(this.streamKey, this.group, this.groupStartId, {
        MKSTREAM: true,
      });
    } catch (error) {
      if (!String(error).includes("BUSYGROUP")) {
        throw error;
      }
    }
  }

  async start(): Promise<void> {
    if (this.started) {
      return;
    }
    this.started = true;
    this.touchActivity();
    await this.reconcile();
  }

  async reconcile(): Promise<void> {
    const desired = this.broker.control?.desired(this);
    const state = desired?.state ?? "RUNNING";
    const lanes = desired?.concurrency ?? this.concurrency;
    this.target = this.stopped || state === "DRAINING" ? 0 : lanes;
    for (let index = 0; index < this.target; index += 1) {
      if (this.lanes.has(index)) {
        continue;
      }
      const client = duplicateClient(this.broker.client);
      client.on?.("error", (error) => {
        if (!this.stopped) {
          this.broker.logger.error(
            `consumer client error: ${error instanceof Error ? error.message : String(error)}`,
          );
        }
      });
      if (client.isOpen !== true) {
        await client.connect();
      }
      const consumer = this.laneConsumer(index);
      const lane: Lane = {
        index,
        consumer,
        client,
        promise: Promise.resolve(),
      };
      this.lanes.set(index, lane);
      lane.promise = this.runLane(lane).finally(() => {
        if (this.lanes.get(index) === lane) {
          this.lanes.delete(index);
        }
      });
    }
  }

  stop(): void {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    this.target = 0;
    this.stopController.abort();
    this.broker.control?.wake();
    this.resolveStopped();
  }

  forceClose(): void {
    for (const lane of this.lanes.values()) {
      try {
        lane.client.disconnect();
      } catch {
        // The lane is already closing.
      }
    }
  }

  async join(timeoutMs?: number): Promise<void> {
    const all = Promise.allSettled([...this.lanes.values()].map((lane) => lane.promise));
    if (timeoutMs === undefined) {
      await all;
      return;
    }
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<void>((resolve) => {
      timer = setTimeout(
        () => {
          this.forceClose();
          resolve();
        },
        Math.max(0, timeoutMs),
      );
    });
    await Promise.race([all.then(() => undefined), timeout]);
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }

  wait(): Promise<void> {
    return this.stoppedPromise;
  }

  private async runLane(lane: Lane): Promise<void> {
    const { index, consumer, client } = lane;
    this.broker.logger.info(
      `consumer started | stream: ${this.stream.name} | group: ${this.group} | consumer: ${consumer} | policy: ${this.ackPolicy} | max retries: ${this.maxRetries}`,
    );
    try {
      while (!this.stopped && index < this.target) {
        await this.beat(client, consumer);
        if (this.stopped) {
          break;
        }
        const control = this.broker.control;
        const version = control?.version ?? 0;
        const desired = control?.desired(this);
        if (desired !== undefined && desired.state !== "RUNNING") {
          this.touchActivity();
          await control?.wait(version, Math.max(1000, (this.heartbeatTtl * 1000) / 3));
          this.touchActivity();
          continue;
        }
        const count = desired?.batchSize ?? this.count;
        const [remaining, inFlight] = this.idleState();
        if (this.idleTimeout !== null && idleExpired(remaining, inFlight)) {
          if (await this.drainOrStop(client, consumer)) {
            break;
          }
          continue;
        }
        const block = laneReadBlockMs(
          desired?.blockMs ?? null,
          this.blockMs,
          remaining,
          this.idleTimeout,
        );
        try {
          const claimed = await this.claim(client, consumer, count);
          for (const message of claimed) {
            if (this.stopped) {
              break;
            }
            await this.process(client, message);
          }
          if (this.stopped) {
            break;
          }
          const messages = await this.read(client, consumer, block, count);
          for (const message of messages) {
            if (this.stopped) {
              break;
            }
            await this.process(client, message);
          }
        } catch (error) {
          if (this.stopped) {
            break;
          }
          if (isNoGroup(error)) {
            await this.setup();
            continue;
          }
          this.broker.logger.error(
            `consumer loop error, retrying in ${RETRY_BACKOFF_MS / 1000} s: ${errorText(error)}`,
          );
          await this.sleepUntilStopped(RETRY_BACKOFF_MS);
        }
      }
    } finally {
      await this.unregister(client, consumer);
      try {
        if (client.isOpen !== false) {
          await client.quit();
        }
      } catch {
        // The client was already disconnected.
      }
      this.lanes.delete(index);
      this.broker.logger.info(
        `consumer stopped | stream: ${this.stream.name} | consumer: ${consumer}`,
      );
    }
  }

  private async read(
    client: RedisLike,
    consumer: string,
    blockMs: number,
    count = this.count,
  ): Promise<Message<T>[]> {
    const options: { COUNT: number; BLOCK?: number } = { COUNT: count };
    if (blockMs > 0) {
      options.BLOCK = blockMs;
    }
    const reply = await client.xReadGroup(
      this.group,
      consumer,
      [{ key: this.streamKey, id: ">" }],
      options,
    );
    const entries = parseReadGroupReply(reply).flatMap((stream) => stream.entries);
    if (entries.length > 0) {
      this.touchActivity();
    }
    return entries.map((entry) => this.message(entry, 1, consumer, client));
  }

  private async claim(
    client: RedisLike,
    consumer: string,
    count = this.count,
  ): Promise<Message<T>[]> {
    const pending = parsePendingReply(
      await client.xPendingRange(this.streamKey, this.group, "-", "+", count, {
        IDLE: this.claimIdleMs,
      }),
    );
    const due = pending.filter(
      (entry) =>
        entry.millisecondsSinceLastDelivery >=
        retryWaitMs(this.claimIdleMs, this.backoff, this.maxBackoffMs, entry.deliveriesCounter),
    );
    if (due.length === 0) {
      return [];
    }

    const claimed = parseClaimReply(
      await client.xClaim(
        this.streamKey,
        this.group,
        consumer,
        this.claimIdleMs,
        due.map((entry) => entry.id),
      ),
    );
    if (claimed.length > 0) {
      this.touchActivity();
    }
    const live = new Map<string, StreamEntry>();
    for (const entry of claimed) {
      if (entry !== null) {
        live.set(entry.id, entry);
      }
    }

    const messages: Message<T>[] = [];
    for (const pendingEntry of due) {
      const entry = live.get(pendingEntry.id);
      if (entry === undefined) {
        // Redis 6.2 returns null and leaves a trimmed entry pending; Redis 7+ removes it
        // itself and returns nothing. XRANGE distinguishes a trimmed entry (ack it) from a
        // live entry another consumer claimed between XPENDING and XCLAIM (leave it alone).
        const rows = parseRangeReply(
          await client.xRange(this.streamKey, pendingEntry.id, pendingEntry.id),
        );
        if (rows.length === 0) {
          try {
            await client.xAck(this.streamKey, this.group, pendingEntry.id);
          } catch (error) {
            this.broker.logger.warn(
              `could not acknowledge trimmed entry ${pendingEntry.id}: ${errorText(error)}`,
            );
          }
        }
        continue;
      }
      if (retriesExhausted(this.maxRetries, pendingEntry.deliveriesCounter)) {
        await this.deadLetter(
          client,
          this.message(entry, pendingEntry.deliveriesCounter, consumer, client),
          "retries exhausted",
        );
        continue;
      }
      messages.push(this.message(entry, pendingEntry.deliveriesCounter + 1, consumer, client));
    }
    return messages;
  }

  private message(
    entry: StreamEntry,
    deliveries: number,
    consumer: string,
    client: RedisLike,
  ): Message<T> {
    return new Message<T>(
      entry.id,
      this.stream,
      entry.fields,
      deliveries,
      consumer,
      client,
      this.streamKey,
    );
  }

  private async process(client: RedisLike, message: Message<T>): Promise<void> {
    this.inFlight += 1;
    const started = Date.now();
    const monotonic = performance.now();
    let result: { ok: boolean; dead: boolean } | undefined;
    try {
      result = await this.handle(client, message);
    } finally {
      const work = performance.now() - monotonic;
      this.inFlight -= 1;
      this.processed += 1;
      this.bytesTotal += entrySize(message.raw);
      this.touchActivity();
      if (this.broker.control?.settings.traceRecords === true) {
        await this.writeTrace(client, message, started, work, result).catch((error) => {
          this.broker.logger.debug(
            `could not write the trace record for message ${message.id}: ${error instanceof Error ? error.message : String(error)}`,
          );
        });
      }
      await this.beat(client, message.consumer);
    }
  }

  private async handle(
    client: RedisLike,
    message: Message<T>,
  ): Promise<{ ok: boolean; dead: boolean }> {
    const policy = this.ackPolicy;
    let error: unknown;
    let dead = false;

    if (policy === AckPolicy.ACK_FIRST) {
      await message.ack();
    }
    try {
      for (const middleware of this.middleware) {
        await middleware.onReceive?.(message);
      }
      await this.callChain(message);
      const autoAck = policy === AckPolicy.NACK_ON_ERROR || policy === AckPolicy.ACK_ALWAYS;
      if (autoAck && !message.nacked && !message.rejected) {
        await message.ack();
      }
    } catch (caught) {
      if (caught instanceof AckMessage) {
        await message.ack();
      } else if (caught instanceof NackMessage) {
        message.nack();
        error = caught;
      } else if (caught instanceof RejectMessage) {
        message.reject(caught.message || "rejected");
        error = caught;
      } else if (caught instanceof DecodeError) {
        this.broker.logger.error(
          `message ${message.id} cannot be decoded, sending to DLQ: ${caught.message}`,
        );
        error = caught;
        dead = true;
        await this.deadLetter(client, message, caught.message);
      } else {
        this.broker.logger.error(
          `handler failed for message ${message.id} (delivery ${message.deliveries}): ${errorText(caught)}`,
        );
        error = caught;
        message.error = caught;
        if (!message.rejected) {
          if (policy === AckPolicy.ACK_ALWAYS) {
            await message.ack();
          } else if (policy === AckPolicy.NACK_ON_ERROR || policy === AckPolicy.MANUAL) {
            message.nack();
          }
        }
      }
    }

    if (message.rejected) {
      const reason = message.rejectReason ?? errorText(error) ?? "rejected";
      dead = true;
      await this.deadLetter(client, message, reason || "rejected");
    } else if (
      message.nacked &&
      !message.acked &&
      retriesExhausted(this.maxRetries, message.deliveries)
    ) {
      dead = true;
      await this.deadLetter(client, message, errorText(error) || "nacked");
    }

    await this.after(message, error);
    if (error === undefined && message.acked && !message.rejected) {
      this.succeededTotal += 1;
    } else {
      this.failedTotal += 1;
    }
    return {
      ok: error === undefined && message.acked && !message.rejected,
      dead,
    };
  }

  private async writeTrace(
    client: RedisLike,
    message: Message<T>,
    started: number,
    workMs: number,
    result: { ok: boolean; dead: boolean } | undefined,
  ): Promise<void> {
    const control = this.broker.control;
    if (!control) {
      return;
    }
    const parent = parseTraceparent(
      typeof message.raw.traceparent === "string" ? message.raw.traceparent : null,
    );
    const span = parseTraceparent(message.traceparent ?? null);
    if (parent === null || span === null) {
      return;
    }
    const publishedText = message.id.split("-")[0] ?? "";
    const published = /^\d+$/.test(publishedText) ? Number(publishedText) : started;
    const record: Record<string, string> = {
      trace_id: span.traceId,
      span_id: span.spanId,
      parent_span_id: parent.spanId,
      stream: this.stream.name,
      group: this.group,
      message_id: message.id,
      consumer: message.consumer,
      node_id: control.nodeId,
      delivery: String(message.deliveries),
      published_at: String(published),
      started_at: String(started),
      started_us: String(started * 1000),
      finished_at: String(started + Math.round(workMs)),
      outcome: result?.dead === true ? "dead_letter" : result?.ok === true ? "ok" : "error",
    };
    const key = this.broker.keys.trace(span.traceId);
    await client.xAdd(key, "*", record, {
      TRIM: { strategy: "MAXLEN", strategyModifier: "~", threshold: 1000 },
    });
    await client.expire(key, 3600);
  }

  private async handlerBody(message: Message<T>): Promise<T> {
    const value = message.body;
    const schema = this.stream.schema;
    if (schema === undefined) {
      return value;
    }
    let result: Awaited<ReturnType<(typeof schema)["~standard"]["validate"]>>;
    try {
      result = await schema["~standard"].validate(value);
    } catch (error) {
      throw new DecodeError("body failed validation", { cause: error });
    }
    if ("value" in result) {
      return result.value;
    }
    const detail = result.issues.map((issue) => issue.message ?? "invalid").join("; ");
    throw new DecodeError(`body failed validation: ${detail || "invalid"}`);
  }

  private async callChain(message: Message<T>): Promise<void> {
    let call = async (): Promise<void> => {
      const body = await this.handlerBody(message);
      const result = await this.handler(body, {
        message,
        signal: this.broker.signal,
        broker: this.broker,
        log: captureLogger(this.broker.logger),
      });
      if (result !== undefined && result !== null) {
        for (const target of this.publishReturnTo) {
          await this.broker.publish(target, result);
        }
      }
    };
    for (const middleware of [...this.middleware].reverse()) {
      const next = call;
      call = async () => {
        if (!middleware.consumeScope) {
          await next();
          return;
        }
        await middleware.consumeScope(next, message);
      };
    }
    await call();
  }

  private async after(message: Message<T>, error: unknown): Promise<void> {
    for (const middleware of this.middleware) {
      try {
        await middleware.afterProcessed?.(message, error);
      } catch (caught) {
        this.broker.logger.error(
          `afterProcessed failed in ${middleware.constructor.name}: ${errorText(caught)}`,
        );
      }
    }
  }

  private async deadLetter(client: RedisLike, message: Message<T>, error: string): Promise<void> {
    this.deadLetteredTotal += 1;
    this.broker.logger.warn(`moving message ${message.id} to ${this.dlqKey}: ${error}`);
    const fields = deadLetterEntry(
      message.raw,
      message.id,
      this.stream.name,
      this.group,
      error,
      message.deliveries,
    );
    await moveToDlq(client, this.streamKey, this.group, message.id, this.dlqKey, fields);
    message.acked = true;
    message.nacked = false;
  }

  private async beat(client: RedisLike, consumer: string): Promise<void> {
    if (!this.heartbeat) {
      return;
    }
    const nowMonotonic = performance.now();
    const interval = Math.min(5, Math.max(0.5, this.heartbeatTtl / 3));
    const last = this.lastBeat.get(consumer);
    if (last !== undefined && nowMonotonic < last + interval * 1000) {
      return;
    }
    this.lastBeat.set(consumer, nowMonotonic);
    const now = Date.now();
    try {
      await Promise.all([
        client.set(this.heartbeatKey(consumer), String(Math.floor(now / 1000)), {
          EX: this.heartbeatTtl,
        }),
        client.zAdd(this.registryKey(), {
          score: now + this.heartbeatTtl * 1000,
          value: consumer,
        }),
        client.zRemRangeByScore(this.registryKey(), "-inf", now),
      ]);
    } catch (error) {
      this.broker.logger.error(`heartbeat failed: ${errorText(error)}`);
    }
  }

  private async unregister(client: RedisLike, consumer: string): Promise<void> {
    if (!this.heartbeat) {
      return;
    }
    this.lastBeat.delete(consumer);
    try {
      await Promise.all([
        client.del(this.heartbeatKey(consumer)),
        client.zRem(this.registryKey(), consumer),
      ]);
    } catch (error) {
      this.broker.logger.error(`could not remove heartbeat key: ${errorText(error)}`);
    }
  }

  private async drainOrStop(client: RedisLike, consumer: string): Promise<boolean> {
    if (this.stopped) {
      return true;
    }
    const count = this.broker.control?.desired(this).batchSize ?? this.count;
    const claimed = await this.claim(client, consumer, count);
    for (const message of claimed) {
      await this.process(client, message);
    }
    if (this.stopped) {
      return true;
    }
    const read = await this.read(client, consumer, 0, count);
    for (const message of read) {
      if (this.stopped) {
        break;
      }
      await this.process(client, message);
    }
    if (claimed.length > 0 || read.length > 0) {
      return false;
    }
    const [remaining, inFlight] = this.idleState();
    if (idleExpired(remaining, inFlight)) {
      this.broker.logger.info(
        `consumer idle timeout reached (${this.idleTimeout}s) | stream: ${this.stream.name} | consumer: ${consumer}`,
      );
      this.stop();
      return true;
    }
    return false;
  }

  private idleState(): [number | null, number] {
    if (this.idleTimeout === null) {
      return [null, this.inFlight];
    }
    const now = performance.now();
    return [this.idleTimeout - (now - this.lastActivity) / 1000, this.inFlight];
  }

  private touchActivity(): void {
    this.lastActivity = performance.now();
  }

  private sleepUntilStopped(ms: number): Promise<void> {
    if (this.stopped) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      let timer: NodeJS.Timeout | undefined;
      const done = (): void => {
        if (timer !== undefined) {
          clearTimeout(timer);
        }
        this.stopController.signal.removeEventListener("abort", done);
        resolve();
      };
      timer = setTimeout(done, ms);
      this.stopController.signal.addEventListener("abort", done, { once: true });
    });
  }
}
