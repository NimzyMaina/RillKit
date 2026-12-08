import { randomUUID } from "node:crypto";

import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { parsePendingReply, parseRangeReply, type RedisLike } from "../../src/clients.js";
import {
  AckPolicy,
  Broker,
  currentTraceparent,
  Idempotent,
  type KeyBuilder,
  type Logger,
  Message,
  parseTraceparent,
  RejectMessage,
  type Schema,
  Settings,
  Stream,
  TraceContext,
} from "../../src/index.js";

const REDIS_URL = process.env.REDIS_URL;
const MODE = process.env.RILLKIT_TEST_MODE ?? "standalone";
const CLUSTER_NODES = process.env.RILLKIT_TEST_CLUSTER_NODES;
const enabled = MODE === "cluster" ? CLUSTER_NODES !== undefined : REDIS_URL !== undefined;
const integration = enabled ? describe : describe.skip;

const logger: Logger = {
  debug: () => {},
  info: () => {},
  warn: () => {},
  error: () => {},
};

let keys: KeyBuilder;
const cleanup = new Set<string>();
let settings: Settings;
let admin: RedisLike;

function makeStream<T = unknown>(prefix: string, group = "g"): Stream<T> {
  const stream = new Stream<T>(`${prefix}-${randomUUID()}`, { group });
  cleanup.add(keys.stream(stream));
  cleanup.add(keys.dlq(stream));
  cleanup.add(keys.consumers(stream, group));
  return stream;
}

function broker(): Broker {
  return new Broker({ settings, logger });
}

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 5000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() >= deadline) {
      throw new Error(`condition was not met within ${timeoutMs} ms`);
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

function settle(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`timed out after ${timeoutMs} ms`)), timeoutMs);
      }),
    ]);
  } finally {
    if (timer !== undefined) {
      clearTimeout(timer);
    }
  }
}

async function pending(stream: Stream, group = "g"): Promise<number> {
  return parsePendingReply(
    await admin.xPendingRange(keys.stream(stream), group, "-", "+", 100, { IDLE: 0 }),
  ).length;
}

integration("data plane integration", () => {
  beforeAll(async () => {
    if (MODE === "cluster") {
      if (CLUSTER_NODES === undefined) {
        throw new Error("RILLKIT_TEST_CLUSTER_NODES is required for cluster tests");
      }
      settings = new Settings({
        mode: "cluster",
        clusterNodes: CLUSTER_NODES.split(","),
        keyLayout: "hashtag",
      });
    } else {
      if (REDIS_URL === undefined) {
        throw new Error("REDIS_URL is required for integration tests");
      }
      settings = new Settings({ url: REDIS_URL });
    }
    keys = settings.keyBuilder();
    admin = settings.client();
    await admin.connect();
  });

  afterEach(async () => {
    for (const key of cleanup) {
      await admin.del(key);
    }
    cleanup.clear();
  });

  afterAll(async () => {
    await admin.quit();
  });

  it("publishes and consumes a JSON body", async () => {
    const stream = makeStream<{ id: number }>("basic");
    const seen: Array<{ body: { id: number }; id: string; deliveries: number }> = [];
    const instance = broker();
    instance.subscribe(
      stream,
      (body, context) => {
        seen.push({ body, id: context.message.id, deliveries: context.message.deliveries });
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      const id = await instance.publish(stream, { id: 1 });
      await waitUntil(() => seen.length === 1);
      expect(seen[0]).toEqual({ body: { id: 1 }, id, deliveries: 1 });
      expect(await instance.activeWorkers(stream)).toHaveLength(1);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
    await waitUntil(async () => {
      const workers = (await admin.zRangeByScore(
        keys.consumers(stream, "g"),
        Date.now(),
        "+inf",
      )) as string[];
      return workers.length === 0;
    });
  });

  it("retries a failed message and then succeeds", async () => {
    const stream = makeStream<{ n: number }>("retry");
    const calls: Array<{ n: number; deliveries: number }> = [];
    const instance = broker();
    instance.subscribe(
      stream,
      (body, context) => {
        calls.push({ n: body.n, deliveries: context.message.deliveries });
        if (calls.length === 1) {
          throw new Error("first attempt fails");
        }
      },
      { maxRetries: 2, claimIdleMs: 50, blockMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, { n: 7 });
      await waitUntil(() => calls.length >= 2);
      expect(calls).toEqual([
        { n: 7, deliveries: 1 },
        { n: 7, deliveries: 2 },
      ]);
      expect(Number(await admin.xLen(keys.dlq(stream)))).toBe(0);
      expect(await pending(stream)).toBe(0);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("moves an exhausted message to the DLQ with context", async () => {
    const stream = makeStream<{ n: number }>("dlq");
    let calls = 0;
    const instance = broker();
    instance.subscribe(
      stream,
      () => {
        calls += 1;
        throw new Error("boom");
      },
      { maxRetries: 0, claimIdleMs: 50, blockMs: 50 },
    );
    await instance.start();
    try {
      const id = await instance.publish(stream, { n: 1 });
      await waitUntil(async () => calls === 1 && Number(await admin.xLen(keys.dlq(stream))) === 1);
      const entries = parseRangeReply(await admin.xRange(keys.dlq(stream), "-", "+"));
      expect(entries).toHaveLength(1);
      expect(entries[0]?.fields).toMatchObject({
        data: '{"n":1}',
        "x-original-id": id,
        "x-stream": stream.name,
        "x-group": "g",
        "x-error": "boom",
        "x-deliveries": "1",
      });
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("ACK_ALWAYS acknowledges a failed handler and never retries", async () => {
    const stream = makeStream("ack-always");
    let calls = 0;
    const instance = broker();
    instance.subscribe(
      stream,
      () => {
        calls += 1;
        throw new Error("drop me");
      },
      { ackPolicy: AckPolicy.ACK_ALWAYS, maxRetries: 3, claimIdleMs: 50, blockMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {});
      await waitUntil(() => calls === 1);
      await settle(150);
      expect(calls).toBe(1);
      expect(Number(await admin.xLen(keys.dlq(stream)))).toBe(0);
      expect(await pending(stream)).toBe(0);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("ACK_FIRST acknowledges before the handler runs", async () => {
    const stream = makeStream("ack-first");
    let calls = 0;
    const instance = broker();
    instance.subscribe(
      stream,
      () => {
        calls += 1;
        throw new Error("lost on purpose");
      },
      { ackPolicy: AckPolicy.ACK_FIRST, maxRetries: 3, claimIdleMs: 50, blockMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {});
      await waitUntil(() => calls === 1);
      await settle(150);
      expect(calls).toBe(1);
      expect(await pending(stream)).toBe(0);
      expect(Number(await admin.xLen(keys.dlq(stream)))).toBe(0);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("MANUAL waits for the handler to acknowledge", async () => {
    const stream = makeStream("manual");
    let acked = false;
    const instance = broker();
    instance.subscribe(
      stream,
      async (_body, context) => {
        await context.message.ack();
        acked = true;
      },
      { ackPolicy: AckPolicy.MANUAL, blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {});
      await waitUntil(() => acked);
      await waitUntil(async () => (await pending(stream)) === 0);
      expect(Number(await admin.xLen(keys.dlq(stream)))).toBe(0);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("nack exhausts retries and dead-letters with nacked", async () => {
    const stream = makeStream("nack");
    let calls = 0;
    const instance = broker();
    instance.subscribe(
      stream,
      (_body, context) => {
        calls += 1;
        context.message.nack();
      },
      { maxRetries: 0, claimIdleMs: 50, blockMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {});
      await waitUntil(async () => Number(await admin.xLen(keys.dlq(stream))) === 1);
      expect(calls).toBe(1);
      const entries = parseRangeReply(await admin.xRange(keys.dlq(stream), "-", "+"));
      expect(entries[0]?.fields["x-error"]).toBe("nacked");
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("a rejection goes straight to the DLQ", async () => {
    const stream = makeStream("reject");
    const instance = broker();
    instance.subscribe(
      stream,
      (_body, context) => {
        context.message.reject("bad input");
      },
      { maxRetries: 3, claimIdleMs: 50, blockMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {});
      await waitUntil(async () => Number(await admin.xLen(keys.dlq(stream))) === 1);
      const entries = parseRangeReply(await admin.xRange(keys.dlq(stream), "-", "+"));
      expect(entries[0]?.fields["x-error"]).toBe("bad input");
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("a RejectMessage exception also dead-letters immediately", async () => {
    const stream = makeStream("reject-exception");
    const instance = broker();
    instance.subscribe(
      stream,
      () => {
        throw new RejectMessage("never valid");
      },
      { maxRetries: 3, claimIdleMs: 50, blockMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {});
      await waitUntil(async () => Number(await admin.xLen(keys.dlq(stream))) === 1);
      const entries = parseRangeReply(await admin.xRange(keys.dlq(stream), "-", "+"));
      expect(entries[0]?.fields["x-error"]).toBe("never valid");
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("replays a chosen DLQ entry with replacement data", async () => {
    const stream = makeStream("replay");
    let calls = 0;
    const instance = broker();
    instance.subscribe(
      stream,
      () => {
        calls += 1;
        throw new Error("fail");
      },
      { maxRetries: 0, claimIdleMs: 50, blockMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, { broken: true });
      await waitUntil(async () => calls === 1 && Number(await admin.xLen(keys.dlq(stream))) === 1);
      const dlqEntries = parseRangeReply(await admin.xRange(keys.dlq(stream), "-", "+"));
      const dlqId = dlqEntries[0]?.id;
      expect(dlqId).toBeDefined();
      const [moved, missing] = await instance.replayDlqEntries(stream, [dlqId as string], {
        [dlqId as string]: '{"fixed":true}',
      });
      expect(moved).toBe(1);
      expect(missing).toEqual([]);
      const replayed = parseRangeReply(await admin.xRange(keys.stream(stream), "-", "+")).at(-1);
      expect(replayed?.fields.data).toBe('{"fixed":true}');
      expect(replayed?.fields["x-error"]).toBeUndefined();
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("keeps the DLQ entry when the stream key holds another type", async () => {
    const stream = makeStream("replay-wrongtype");
    const instance = broker();
    await instance.start();
    try {
      const dlqId = await admin.xAdd(keys.dlq(stream), "*", { data: "{}" });
      await admin.set(keys.stream(stream), "not-a-stream");

      await expect(instance.replayDlq(stream)).rejects.toThrow(/not a stream/);

      const entries = parseRangeReply(await admin.xRange(keys.dlq(stream), "-", "+"));
      expect(entries.map((entry) => entry.id)).toEqual([dlqId]);
      await expect(admin.xLen(keys.stream(stream))).rejects.toThrow(/WRONGTYPE/);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("keeps a message pending when the DLQ key holds another type", async () => {
    const stream = makeStream("dlq-wrongtype");
    let calls = 0;
    const errors: string[] = [];
    const instance = new Broker({
      settings,
      logger: {
        debug: () => {},
        info: () => {},
        warn: () => {},
        error: (message) => {
          errors.push(message);
        },
      },
    });
    instance.subscribe(
      stream,
      () => {
        calls += 1;
        throw new Error("boom");
      },
      { maxRetries: 0, claimIdleMs: 100, blockMs: 50 },
    );
    await admin.set(keys.dlq(stream), "not-a-stream");
    await instance.start();
    try {
      await instance.publish(stream, { n: 1 });
      await waitUntil(() => calls >= 1);
      // The lane logs after the destination check rejects; that is the end of the failed move.
      await waitUntil(() => errors.some((line) => line.includes("is not a stream")));
      expect(await pending(stream)).toBe(1);
      await expect(admin.xLen(keys.dlq(stream))).rejects.toThrow(/WRONGTYPE/);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("publishes a batch and applies MAXLEN exactly", async () => {
    const stream = makeStream("many");
    const instance = broker();
    await instance.start();
    try {
      const ids = await instance.publishMany(stream, [{ n: 1 }, { n: 2 }, { n: 3 }], {
        maxlen: 2,
        approximate: false,
      });
      expect(ids).toHaveLength(3);
      expect(new Set(ids).size).toBe(3);
      expect(Number(await admin.xLen(keys.stream(stream)))).toBe(2);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("runs the requested number of lanes and lists them", async () => {
    const stream = makeStream<{ n: number }>("lanes");
    const seen: number[] = [];
    const instance = broker();
    const subscriber = instance.subscribe(
      stream,
      (body) => {
        seen.push(body.n);
      },
      { concurrency: 2, blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      await waitUntil(async () => (await instance.activeWorkers(stream)).length === 2);
      await instance.publishMany(stream, [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }]);
      await waitUntil(() => seen.length === 4);
      expect(subscriber.laneCount).toBe(2);
      expect((await instance.activeWorkers(stream)).sort()).toEqual(
        [subscriber.laneConsumer(0), subscriber.laneConsumer(1)].sort(),
      );
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("stops a lane after idleTimeout and removes its heartbeat", async () => {
    const stream = makeStream("idle");
    let seen = 0;
    const instance = broker();
    const subscriber = instance.subscribe(
      stream,
      () => {
        seen += 1;
      },
      // blockMs is deliberately longer than idleTimeout: the read must be clamped.
      { idleTimeout: 0.3, blockMs: 5000, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {});
      await waitUntil(() => seen === 1);
      await withTimeout(subscriber.wait(), 3000);
      expect(subscriber.isAlive()).toBe(false);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
    await waitUntil(async () => {
      const workers = (await admin.zRangeByScore(
        keys.consumers(stream, "g"),
        Date.now(),
        "+inf",
      )) as string[];
      return workers.length === 0;
    });
  });

  it("recreates the group after the stream was deleted", async () => {
    const stream = makeStream("nogroup");
    let seen = 0;
    const instance = broker();
    instance.subscribe(
      stream,
      () => {
        seen += 1;
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      await admin.del(keys.stream(stream));
      await instance.publish(stream, {});
      await waitUntil(() => seen === 1, 8000);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("drops an entry trimmed while it was pending", async () => {
    const stream = makeStream("trimmed");
    const streamKey = keys.stream(stream);
    await admin.xGroupCreate(streamKey, "g", "0", { MKSTREAM: true });
    const id = await admin.xAdd(streamKey, "*", { data: '{"n":1}' });
    await admin.xReadGroup("g", "dead-consumer", [{ key: streamKey, id: ">" }], {
      COUNT: 1,
    });
    await admin.xDel(streamKey, id);
    let calls = 0;
    const instance = broker();
    instance.subscribe(
      stream,
      () => {
        calls += 1;
      },
      { claimIdleMs: 1, blockMs: 50, maxRetries: 3 },
    );
    await instance.start();
    try {
      await waitUntil(async () => (await pending(stream)) === 0);
      await settle(100);
      expect(calls).toBe(0);
      expect(Number(await admin.xLen(keys.dlq(stream)))).toBe(0);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("creates a group once and purges a DLQ", async () => {
    const stream = makeStream("group");
    const instance = broker();
    await instance.start();
    try {
      expect(await instance.createGroup(stream, "extra", "0")).toBe(true);
      expect(await instance.createGroup(stream, "extra", "0")).toBe(false);
      await admin.xAdd(keys.dlq(stream), "*", { data: "{}" });
      expect(await instance.purgeDlq(stream)).toBe(1);
      expect(Number(await admin.xLen(keys.dlq(stream)))).toBe(0);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("runs until the external signal aborts", async () => {
    const stream = makeStream("run");
    let seen = 0;
    const instance = broker();
    instance.subscribe(
      stream,
      () => {
        seen += 1;
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    const controller = new AbortController();
    const running = instance.run({
      signal: controller.signal,
      handleSignals: false,
      shutdownTimeoutMs: 2000,
    });
    await waitUntil(() => instance.subscribers[0]?.laneCount === 1);
    await instance.publish(stream, {});
    await waitUntil(() => seen === 1);
    controller.abort();
    await withTimeout(running, 3000);
    expect(instance.signal.aborted).toBe(true);
  });

  it("does not idle-stop while a handler is in flight", async () => {
    const stream = makeStream("idle-in-flight");
    let started = false;
    let finished = false;
    const instance = broker();
    const subscriber = instance.subscribe(
      stream,
      async () => {
        started = true;
        await new Promise((resolve) => setTimeout(resolve, 600));
        finished = true;
      },
      { idleTimeout: 0.2, blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {});
      await waitUntil(() => started);
      await settle(300);
      expect(finished).toBe(false);
      await waitUntil(() => finished);
      await withTimeout(subscriber.wait(), 3000);
      expect(subscriber.isAlive()).toBe(false);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("Idempotent acknowledges a duplicate key without running the handler again", async () => {
    const stream = makeStream<{ rid: string }>("idempotent");
    const handled: string[] = [];
    const marker = keys.idempotency(stream, "a");
    cleanup.add(marker);
    const instance = new Broker({
      settings,
      logger,
      middlewares: [new Idempotent((message) => (message.body as { rid: string }).rid)],
    });
    instance.subscribe(
      stream,
      (body) => {
        handled.push(body.rid);
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, { rid: "a" });
      await instance.publish(stream, { rid: "a" });
      await waitUntil(() => handled.length === 1);
      await settle(150);
      expect(handled).toEqual(["a"]);
      expect(Number(await admin.exists(marker))).toBe(1);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("propagates a trace from the published entry through a handler publish", async () => {
    const input = makeStream("trace-in");
    const output = makeStream("trace-out");
    let handlerTrace: string | null = null;
    const instance = new Broker({
      settings,
      logger,
      middlewares: [new TraceContext()],
    });
    instance.subscribe(
      input,
      async (_body, context) => {
        handlerTrace = currentTraceparent();
        await context.broker.publish(output, { ok: true });
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(input, { n: 1 });
      await waitUntil(() => handlerTrace !== null);
      await waitUntil(async () => Number(await admin.xLen(keys.stream(output))) === 1);
      const inputEntry = parseRangeReply(await admin.xRange(keys.stream(input), "-", "+"))[0];
      const outputEntry = parseRangeReply(await admin.xRange(keys.stream(output), "-", "+"))[0];
      const inputSpan = parseTraceparent(inputEntry?.fields.traceparent);
      const outputSpan = parseTraceparent(outputEntry?.fields.traceparent);
      if (handlerTrace === null) {
        throw new Error("handler did not run inside a trace");
      }
      const handlerSpan = parseTraceparent(handlerTrace);
      expect(inputSpan).not.toBeNull();
      expect(outputSpan).not.toBeNull();
      expect(handlerSpan).not.toBeNull();
      expect(handlerSpan?.traceId).toBe(inputSpan?.traceId);
      expect(handlerSpan?.spanId).not.toBe(inputSpan?.spanId);
      expect(outputSpan?.traceId).toBe(inputSpan?.traceId);
      expect(outputSpan?.spanId).not.toBe(handlerSpan?.spanId);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("validates a body with an optional Standard Schema", async () => {
    const schema: Schema<{ id: number }> = {
      "~standard": {
        validate: (value) => {
          if (
            typeof value === "object" &&
            value !== null &&
            "id" in value &&
            typeof (value as { id: unknown }).id === "number"
          ) {
            return { value: value as { id: number } };
          }
          return { issues: [{ message: "id is required" }] };
        },
      },
    };
    const stream = new Stream<{ id: number }>(`schema-${randomUUID()}`, {
      group: "g",
      schema,
    });
    cleanup.add(keys.stream(stream));
    cleanup.add(keys.dlq(stream));
    cleanup.add(keys.consumers(stream, "g"));
    const seen: number[] = [];
    const instance = broker();
    instance.subscribe(
      stream,
      (body) => {
        seen.push(body.id);
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      await instance.publish(stream, {} as { id: number });
      await waitUntil(async () => Number(await admin.xLen(keys.dlq(stream))) === 1);
      expect(seen).toEqual([]);
      const invalid = parseRangeReply(await admin.xRange(keys.dlq(stream), "-", "+"));
      expect(invalid[0]?.fields["x-error"]).toContain("body failed validation");
      await instance.publish(stream, { id: 1 });
      await waitUntil(() => seen.length === 1);
      expect(seen).toEqual([1]);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("exposes Message in the handler context", async () => {
    const stream = makeStream("message");
    let message: Message | undefined;
    const instance = broker();
    instance.subscribe(
      stream,
      (_body, context) => {
        message = context.message;
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      const id = await instance.publish(stream, { hello: "world" });
      await waitUntil(() => message !== undefined);
      expect(message).toBeInstanceOf(Message);
      expect(message?.id).toBe(id);
      expect(message?.body).toEqual({ hello: "world" });
      expect(message?.stream.name).toBe(stream.name);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });
});
