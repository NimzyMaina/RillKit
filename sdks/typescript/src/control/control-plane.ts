/** The worker side of the RillKit control plane, for `valkey` mode. */
import type { Broker } from "../broker.js";
import {
  duplicateClient,
  isCluster,
  parseRangeReply,
  parseStringArray,
  type RedisLike,
  sameSlot,
  toText,
} from "../clients.js";
import { type Control, defaultNodeId } from "../config.js";
import { entrySize, type Subscriber } from "../consumer.js";
import { ConfigurationError } from "../exceptions.js";
import { LogCapture, readLogs } from "../logs.js";
import { Stream } from "../stream.js";
import {
  type ActionPlan,
  type Desired,
  type DirectivePlan,
  planDirective,
  resolveDesired,
} from "./directives.js";
import type { Relay } from "./relay.js";

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseHash(value: unknown): Record<string, string> {
  const result: Record<string, string> = {};
  if (value instanceof Map) {
    for (const [key, item] of value) {
      result[toText(key)] = toText(item);
    }
    return result;
  }
  if (isRecord(value)) {
    for (const [key, item] of Object.entries(value)) {
      result[key] = toText(item);
    }
  }
  return result;
}

function groupInfo(reply: unknown, group: string): { lag: number | null; pending: number | null } {
  if (!Array.isArray(reply)) {
    return { lag: null, pending: null };
  }
  for (const item of reply) {
    if (!isRecord(item) || toText(item.name) !== group) {
      continue;
    }
    return {
      lag: typeof item.lag === "number" ? item.lag : null,
      pending: typeof item.pending === "number" ? item.pending : null,
    };
  }
  return { lag: null, pending: null };
}

function delay(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Wait for `promise`, or give up after `ms`. The timer never outlives the wait. */
export async function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T | undefined> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<undefined>((resolve) => {
        timer = setTimeout(() => resolve(undefined), ms);
      }),
    ]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

/**
 * WATCH state belongs to the connection, and an `EXEC` clears every WATCH on it. Serialize the
 * conditional state writes per connection so two applies cannot share one WATCH, and one EXEC
 * cannot silently clear the other's.
 */
const stateWriteQueues = new WeakMap<RedisLike, Promise<unknown>>();

async function serializeStateWrite<T>(client: RedisLike, action: () => Promise<T>): Promise<T> {
  const previous = stateWriteQueues.get(client) ?? Promise.resolve();
  let release!: () => void;
  const current = new Promise<void>((resolve) => {
    release = resolve;
  });
  stateWriteQueues.set(client, current);
  try {
    await previous;
    return await action();
  } finally {
    release();
    if (stateWriteQueues.get(client) === current) {
      stateWriteQueues.delete(client);
    }
  }
}

/**
 * Record a directive id and write the desired state in one same-slot transaction, once.
 * Returns false when the id was already recorded.
 *
 * The keys share a slot outside a cluster and under `HashTagKeys`; there `WATCH` + `MULTI` +
 * `EXEC` commit the dedup marker and the state together, so a crash between them cannot make a
 * peer answer `DUPLICATE` for state that was never stored. A cluster client has no `WATCH` of
 * its own, so the node that owns the slot runs the transaction. With `PlainKeys` on a cluster
 * the keys cannot share a transaction; the ordered fallback is safe because writing the same
 * desired state twice changes nothing.
 */
export async function writeState(
  client: RedisLike,
  dedup: string,
  key: string,
  fields: Record<string, string>,
): Promise<boolean> {
  if (!isCluster(client) || sameSlot(dedup, key)) {
    const target =
      (!isCluster(client) ? client : await client.getNodeClientForKey?.(dedup)) ?? client;
    const watch = target.watch;
    if (watch !== undefined) {
      return serializeStateWrite(target, async () => {
        await watch.call(target, dedup);
        try {
          if (Number(await target.exists(dedup)) > 0) {
            return false;
          }
          const transaction = target.multi();
          transaction.set(dedup, "1", { EX: 60 });
          transaction.hSet(key, fields);
          await transaction.exec();
          return true;
        } catch {
          // The watched key changed (another node applied the same directive) or the socket
          // moved. Either way the directive's state is not ours to write.
          return false;
        } finally {
          await target.unwatch?.();
        }
      });
    }
  }
  const applied = await client.set(dedup, "1", { NX: true, EX: 60 });
  if (applied === null) {
    return false;
  }
  await client.hSet(key, fields);
  return true;
}

interface ControlSubscription {
  readonly stream: { readonly name: string };
  readonly group: string;
}

export class ControlPlane {
  readonly broker: Broker;
  readonly settings: Control;
  readonly nodeId: string;
  readonly startedAt: number;
  version = 0;
  relay: Relay | undefined;

  private hashes = new Map<string, Record<string, string>>();
  private waiters: Array<() => void> = [];
  private started = false;
  private stopping = false;
  private listenerPromise: Promise<void> | undefined;
  private listenerStop: (() => void) | undefined;
  private readonly rateMarks = new Map<Subscriber<unknown>, [number, number]>();

  constructor(broker: Broker, settings: Control) {
    this.broker = broker;
    this.settings = settings;
    this.nodeId = settings.nodeId ?? defaultNodeId();
    this.startedAt = Math.floor(Date.now() / 1000);
  }

  private get client(): RedisLike {
    return this.broker.client;
  }

  get keys() {
    return this.broker.keys;
  }

  async start(): Promise<void> {
    if (this.started) {
      return;
    }
    this.started = true;
    this.stopping = false;
    await this.beat();
    if (this.settings.mode === "relay") {
      try {
        const { Relay } = await import("./relay.js");
        this.relay = new Relay(this, this.settings);
        this.relay.start();
      } catch (error) {
        throw new ConfigurationError(
          `control mode "relay" needs the ws package: npm install ws (${error instanceof Error ? error.message : String(error)})`,
        );
      }
    }
    this.listenerPromise = this.listen();
  }

  async stop(timeoutMs?: number): Promise<void> {
    if (this.stopping) {
      return;
    }
    this.stopping = true;
    this.wake();
    if (this.relay !== undefined) {
      await this.relay.stop(timeoutMs);
    }
    this.listenerStop?.();
    if (this.listenerPromise !== undefined) {
      if (timeoutMs === undefined) {
        await this.listenerPromise;
      } else {
        await withTimeout(this.listenerPromise, timeoutMs);
      }
    }
    try {
      await Promise.all([
        this.client.del(this.keys.node(this.nodeId)),
        this.client.zRem(this.keys.nodes(), this.nodeId),
      ]);
    } catch (error) {
      this.broker.logger.error(
        `could not remove the node heartbeat: ${error instanceof Error ? error.message : String(error)}`,
      );
    }
  }

  private stateKeys(): string[] {
    const keys = [this.keys.stateGlobal(), this.keys.stateNode(this.nodeId)];
    for (const subscriber of this.broker.subscribers) {
      const key = this.keys.stateStream(subscriber.stream, subscriber.group);
      if (!keys.includes(key)) {
        keys.push(key);
      }
    }
    return keys;
  }

  async hydrate(): Promise<boolean> {
    const hashes = new Map<string, Record<string, string>>();
    for (const key of this.stateKeys()) {
      hashes.set(key, parseHash(await this.client.hGetAll(key)));
    }
    let changed = false;
    for (const [key, value] of hashes) {
      const previous = this.hashes.get(key);
      if (previous === undefined || JSON.stringify(previous) !== JSON.stringify(value)) {
        changed = true;
      }
    }
    if (hashes.size !== this.hashes.size) {
      changed = true;
    }
    if (!changed) {
      return false;
    }
    this.hashes = hashes;
    this.version += 1;
    this.wake();
    if (this.started) {
      await Promise.all(this.broker.subscribers.map((subscriber) => subscriber.reconcile()));
    }
    return true;
  }

  desired(subscriber?: ControlSubscription): Desired {
    const stream =
      subscriber === undefined
        ? undefined
        : this.hashes.get(
            this.keys.stateStream(new Stream(subscriber.stream.name), subscriber.group),
          );
    return resolveDesired(
      this.hashes.get(this.keys.stateGlobal()),
      stream,
      this.hashes.get(this.keys.stateNode(this.nodeId)),
      subscriber === undefined ? null : [subscriber.stream.name, subscriber.group],
    );
  }

  async wait(version: number, timeoutMs: number): Promise<void> {
    if (this.version !== version || this.stopping) {
      return;
    }
    await new Promise<void>((resolve) => {
      let done = false;
      const waiter = (): void => {
        if (done) {
          return;
        }
        done = true;
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(waiter, Math.max(1, timeoutMs));
      this.waiters.push(waiter);
    });
  }

  wake(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const waiter of waiters) {
      waiter();
    }
  }

  private channels(): string[] {
    return [this.keys.broadcastChannel(), this.keys.nodeChannel(this.nodeId)];
  }

  private async listen(): Promise<void> {
    let backoff = 1000;
    while (!this.stopping) {
      let subscriber: RedisLike | undefined;
      let heartbeat: NodeJS.Timeout | undefined;
      let refresh: NodeJS.Timeout | undefined;
      try {
        subscriber = duplicateClient(this.client);
        subscriber.on?.("error", (error) => {
          if (!this.stopping) {
            this.broker.logger.warn(
              `control subscriber error: ${error instanceof Error ? error.message : String(error)}`,
            );
          }
        });
        if (subscriber.isOpen !== true) {
          await subscriber.connect();
        }
        const listener = (): void => {
          void this.hydrate().catch((error) => {
            this.broker.logger.warn(
              `control hydrate failed: ${error instanceof Error ? error.message : String(error)}`,
            );
          });
        };
        if (isCluster(subscriber) && subscriber.sSubscribe !== undefined) {
          await subscriber.sSubscribe(this.channels(), listener);
        } else if (subscriber.subscribe !== undefined) {
          await subscriber.subscribe(this.channels(), listener);
        } else {
          throw new Error("the Redis client does not support Pub/Sub");
        }
        await this.hydrate();
        backoff = 1000;
        heartbeat = setInterval(
          () => {
            void this.beat().catch((error) => {
              this.broker.logger.warn(
                `control heartbeat failed: ${error instanceof Error ? error.message : String(error)}`,
              );
            });
          },
          Math.max(1000, this.settings.heartbeatInterval * 1000),
        );
        refresh = setInterval(
          () => {
            void this.hydrate().catch((error) => {
              this.broker.logger.warn(
                `control refresh failed: ${error instanceof Error ? error.message : String(error)}`,
              );
            });
          },
          Math.max(1000, this.settings.refreshInterval * 1000),
        );
        await new Promise<void>((resolve) => {
          this.listenerStop = resolve;
          if (this.stopping) {
            resolve();
          }
        });
      } catch (error) {
        if (this.stopping) {
          break;
        }
        this.broker.logger.warn(
          `control listener error, reconnecting in ${backoff / 1000} s: ${error instanceof Error ? error.message : String(error)}`,
        );
        await delay(backoff);
        backoff = Math.min(backoff * 2, 30_000);
      } finally {
        if (heartbeat !== undefined) {
          clearInterval(heartbeat);
        }
        if (refresh !== undefined) {
          clearInterval(refresh);
        }
        this.listenerStop = undefined;
        if (subscriber !== undefined && subscriber.isOpen !== false) {
          try {
            await subscriber.quit();
          } catch {
            // The subscriber is already closed.
          }
        }
      }
    }
  }

  private async beat(): Promise<void> {
    if (this.stopping) {
      return;
    }
    const now = Date.now();
    const ttl = Math.max(3, Math.round(this.settings.heartbeatInterval * 3));
    let report: Record<string, unknown>;
    try {
      report = await this.telemetry();
    } catch {
      report = this.nodeReport();
    }
    const workers = isRecord(report.workers) ? report.workers : {};
    const key = this.keys.node(this.nodeId);
    await Promise.all([
      this.client.hSet(key, {
        state: toText(workers.state),
        active_workers: toText(workers.active),
        in_flight: toText(workers.in_flight),
        started_at: String(this.startedAt),
        updated_at: String(now),
        telemetry: JSON.stringify(report),
      }),
      this.client.expire(key, ttl),
      this.client.zAdd(this.keys.nodes(), {
        score: now + ttl * 1000,
        value: this.nodeId,
      }),
      this.client.zRemRangeByScore(this.keys.nodes(), "-inf", now),
    ]);
  }

  private nodeReport(): Record<string, unknown> {
    const subscribers = this.broker.subscribers;
    const first = subscribers[0];
    const desired = first === undefined ? this.desired() : this.desired(first);
    return {
      type: "TELEMETRY_REPORT",
      node_id: this.nodeId,
      timestamp: Math.floor(Date.now() / 1000),
      keys: this.keys.describe(),
      workers: {
        active: subscribers.reduce((sum, subscriber) => sum + subscriber.laneCount, 0),
        in_flight: subscribers.reduce((sum, subscriber) => sum + subscriber.inFlight, 0),
        state: this.desired().state,
        poll_ms: desired.blockMs,
        batch_size: desired.batchSize,
        cpu_pct: null,
        mem_mb: null,
      },
      streams: [],
    };
  }

  async telemetry(): Promise<Record<string, unknown>> {
    const report = this.nodeReport();
    const streams: Array<Record<string, unknown>> = [];
    for (const subscriber of this.broker.subscribers) {
      let lag: number | null = null;
      let pending: number | null = null;
      try {
        const info = groupInfo(
          await this.client.xInfoGroups(subscriber.streamKey),
          subscriber.group,
        );
        lag = info.lag;
        pending = info.pending;
      } catch {
        // The stream or group may not exist yet.
      }
      let dlqLength: number | null = null;
      try {
        dlqLength = Number(await this.client.xLen(subscriber.dlqKey));
      } catch {
        // The DLQ does not exist until the first failure.
      }
      streams.push({
        stream: subscriber.stream.name,
        group: subscriber.group,
        stream_key: subscriber.streamKey,
        dlq_key: subscriber.dlqKey,
        lag,
        pending,
        ack_rate_sec: this.rate(subscriber),
        concurrency: subscriber.laneCount,
        state: this.desired(subscriber).state,
        succeeded_total: subscriber.succeededTotal,
        failed_total: subscriber.failedTotal,
        dead_lettered_total: subscriber.deadLetteredTotal,
        bytes_total: subscriber.bytesTotal,
        dlq_length: dlqLength,
        attempts_total: subscriber.attemptsTotal,
        wait_ms_total: subscriber.waitMsTotal,
        work_ms_total: subscriber.workMsTotal,
      });
    }
    report.streams = streams;
    return report;
  }

  async browse(
    streamName: string,
    group: string,
    source = "stream",
    before?: string,
    count = 50,
    ids?: string[],
    after?: string,
  ): Promise<Record<string, unknown>> {
    const stream = new Stream(streamName, { group });
    const key = source === "dlq" ? this.keys.dlq(stream) : this.keys.stream(stream);
    const payloads = this.settings.inspectMessages;
    let rows: ReturnType<typeof parseRangeReply> = [];
    if (ids !== undefined && ids.length > 0) {
      for (const id of ids) {
        rows.push(...parseRangeReply(await this.client.xRange(key, id, id)));
      }
    } else if (after !== undefined) {
      rows = parseRangeReply(
        await this.client.xRange(key, `(${after}`, "+", { COUNT: count }),
      ).reverse();
    } else {
      rows = parseRangeReply(
        await this.client.xRevRange(key, before === undefined ? "+" : `(${before}`, "-", {
          COUNT: count,
        }),
      );
    }
    const messages = rows.map((entry) => {
      const visible = Object.fromEntries(
        Object.entries(entry.fields).filter(([name]) => !name.startsWith("x-")),
      );
      const message: Record<string, unknown> = {
        id: entry.id,
        size: entrySize(entry.fields),
        fields: payloads ? visible : null,
        traceparent: payloads ? (visible.traceparent ?? null) : (entry.fields.traceparent ?? null),
        status: null,
        deliveries: null,
        consumer: null,
        idle_ms: null,
      };
      if (source === "dlq") {
        message.dead_letter = {
          original_id: payloads ? (entry.fields["x-original-id"] ?? null) : null,
          stream: payloads ? (entry.fields["x-stream"] ?? null) : null,
          group: payloads ? (entry.fields["x-group"] ?? null) : null,
          deliveries: Number(entry.fields["x-deliveries"] ?? "1"),
          error: payloads ? (entry.fields["x-error"] ?? null) : null,
        };
      }
      return message;
    });
    return {
      messages,
      next_before: rows.length === count ? (rows.at(-1)?.id ?? null) : null,
      total: Number(await this.client.xLen(key)),
      payloads,
      more_after: after !== undefined && rows.length === count,
      as_of: new Date().toISOString(),
    };
  }

  async trace(traceId: string): Promise<Record<string, unknown>> {
    const rows = parseRangeReply(
      await this.client.xRange(this.keys.trace(traceId), "-", "+", {
        COUNT: 1000,
      }),
    );
    const records = rows.map((entry) => {
      const fields = entry.fields;
      return {
        trace_id: fields.trace_id ?? traceId,
        span_id: fields.span_id ?? "",
        parent_span_id: fields.parent_span_id ?? "",
        stream: fields.stream ?? "",
        group: fields.group ?? "",
        message_id: fields.message_id ?? "",
        consumer: fields.consumer ?? "",
        node_id: fields.node_id ?? "",
        delivery: Number(fields.delivery ?? "1"),
        published_at: Number(fields.published_at ?? "0"),
        started_at: Number(fields.started_at ?? "0"),
        ...(fields.started_us === undefined ? {} : { started_us: Number(fields.started_us) }),
        finished_at: Number(fields.finished_at ?? "0"),
        outcome: fields.outcome ?? "error",
      };
    });
    return { trace_id: traceId, records };
  }

  async logs(stream: string, msgId: string): Promise<Record<string, unknown>> {
    return {
      records: await readLogs(this.broker, new Stream(stream), msgId),
    };
  }

  private rate(subscriber: Subscriber<unknown>): number {
    const now = Date.now();
    const [then, before] = this.rateMarks.get(subscriber) ?? [now, subscriber.processed];
    this.rateMarks.set(subscriber, [now, subscriber.processed]);
    return now > then
      ? Math.round(((subscriber.processed - before) / (now - then)) * 1000 * 100) / 100
      : 0;
  }

  async nodes(): Promise<string[]> {
    return parseStringArray(
      await this.client.zRangeByScore(this.keys.nodes(), Date.now(), "+inf"),
    ).sort();
  }

  capabilities(): { inspect_messages: boolean; capture_logs: boolean; trace_records: boolean } {
    return {
      inspect_messages: this.settings.inspectMessages,
      capture_logs: this.broker.middleware.some((middleware) => middleware instanceof LogCapture),
      trace_records: this.settings.traceRecords,
    };
  }

  async apply(directive: unknown): Promise<Record<string, unknown>> {
    let directiveId: string | null = null;
    if (isRecord(directive) && typeof directive.directive_id === "string") {
      directiveId = directive.directive_id;
    }
    let plan: DirectivePlan;
    try {
      plan = planDirective(this.keys, directive);
    } catch (error) {
      return this.ack(directiveId, "REJECTED", {
        error: error instanceof Error ? error.message : String(error),
      });
    }

    // The ACK describes the targeted subscription when the directive names one (spec 5.3), so
    // every status after planning carries the plan's target, not just the final APPLIED.
    const target = "action" in plan ? { stream: plan.stream, group: plan.group } : plan.target;

    try {
      if ("action" in plan) {
        const applied = await this.client.set(this.keys.dedup(directiveId ?? ""), "1", {
          NX: true,
          EX: 60,
        });
        if (applied === null) {
          return this.ack(directiveId, "DUPLICATE", { target });
        }
        const result = await this.act(plan);
        return this.ack(directiveId, "APPLIED", { result, target });
      }

      const fields = {
        ...plan.fields,
        directive_id: directiveId ?? "",
        updated_at: String(Date.now()),
      };
      const applied = await writeState(
        this.client,
        this.keys.dedup(directiveId ?? ""),
        plan.key,
        fields,
      );
      if (!applied) {
        return this.ack(directiveId, "DUPLICATE", { target });
      }
      await this.publish(plan.channel, JSON.stringify({ directive_id: directiveId }));
      await this.hydrate();
      return this.ack(directiveId, "APPLIED", { target });
    } catch (error) {
      return this.ack(directiveId, "FAILED", {
        error: error instanceof Error ? error.message : String(error),
        target,
      });
    }
  }

  private async act(plan: ActionPlan): Promise<Record<string, unknown>> {
    const stream = new Stream(plan.stream, { group: plan.group });
    const action = plan.action;
    if (plan.cmd === "CREATE_STREAM") {
      return {
        created: await this.broker.createGroup(
          stream,
          plan.group,
          typeof action.start === "string" ? action.start : "$",
        ),
      };
    }
    if (plan.cmd === "DELETE_DLQ") {
      if (action.all === true) {
        return { deleted: await this.broker.purgeDlq(stream) };
      }
      return {
        deleted: await this.broker.deleteDlqEntries(
          stream,
          Array.isArray(action.ids) ? action.ids.map(toText) : [],
        ),
      };
    }
    if (typeof action.set_id === "string") {
      await this.client.xGroupSetId(this.keys.stream(stream), plan.group, action.set_id);
      return { set_id: action.set_id };
    }
    if (Array.isArray(action.ids)) {
      const ids = action.ids.map(toText);
      const data = isRecord(action.data)
        ? Object.fromEntries(
            Object.entries(action.data).map(([key, value]) => [key, toText(value)]),
          )
        : {};
      const [replayed, missing] = await this.broker.replayDlqEntries(stream, ids, data);
      return { replayed, missing };
    }
    return {
      replayed: await this.broker.replayDlq(
        stream,
        typeof action.count === "number" ? action.count : 100,
      ),
    };
  }

  private ack(
    directiveId: string | null,
    status: "APPLIED" | "DUPLICATE" | "REJECTED" | "FAILED",
    extra: {
      error?: string;
      target?: { stream: string | null; group: string | null };
      result?: Record<string, unknown>;
    } = {},
  ): Record<string, unknown> {
    let subscriber: Subscriber<unknown> | undefined;
    if (extra.target?.stream) {
      subscriber = this.broker.subscribers.find(
        (candidate) =>
          candidate.stream.name === extra.target?.stream && candidate.group === extra.target?.group,
      );
    }
    const desired = subscriber === undefined ? this.desired() : this.desired(subscriber);
    const lanes =
      subscriber === undefined
        ? this.broker.subscribers.reduce((sum, candidate) => sum + candidate.laneCount, 0)
        : subscriber.laneCount;
    const ack: Record<string, unknown> = {
      type: "DIRECTIVE_ACK",
      directive_id: directiveId,
      node_id: this.nodeId,
      status,
      current_state: {
        concurrency: desired.concurrency ?? lanes,
        state: desired.state,
      },
    };
    if (extra.error !== undefined) {
      ack.error = extra.error;
    }
    if (extra.result !== undefined) {
      ack.result = extra.result;
    }
    return ack;
  }

  private async publish(channel: string, message: string): Promise<void> {
    if (isCluster(this.client) && this.client.sPublish !== undefined) {
      await this.client.sPublish(channel, message);
      return;
    }
    await this.client.publish(channel, message);
  }
}
