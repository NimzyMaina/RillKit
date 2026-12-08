import { randomUUID } from "node:crypto";

import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import type { RedisLike } from "../../src/clients.js";
import {
  Broker,
  Control,
  type KeyBuilder,
  type Logger,
  parseTraceparent,
  Settings,
  Stream,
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

const cleanup = new Set<string>();
let settings: Settings;
let keys: KeyBuilder;
let admin: RedisLike;

function makeStream<T = unknown>(prefix: string, group = "g"): Stream<T> {
  const stream = new Stream<T>(`${prefix}-${randomUUID()}`, { group });
  cleanup.add(keys.stream(stream));
  cleanup.add(keys.dlq(stream));
  cleanup.add(keys.consumers(stream, group));
  cleanup.add(keys.stateStream(stream, group));
  return stream;
}

function valkeyControl(nodeId: string): Control {
  return new Control({
    mode: "valkey",
    nodeId,
    heartbeatInterval: 0.5,
    refreshInterval: 0.5,
  });
}

function broker(control: Control = new Control({ mode: "off" })): Broker {
  return new Broker({ settings, logger, control });
}

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 10_000,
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

integration("valkey control integration", () => {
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
        throw new Error("REDIS_URL is required for standalone tests");
      }
      settings = new Settings({ url: REDIS_URL });
    }
    keys = settings.keyBuilder();
    admin = settings.client();
    await admin.connect();
  });

  beforeEach(async () => {
    await admin.del(keys.stateGlobal());
    await admin.del(keys.nodes());
    for (const node of ["worker-1", "admin-1"]) {
      await admin.del(keys.stateNode(node));
    }
    for (const id of [
      "dir-pause",
      "dir-resume",
      "dir-concurrency",
      "dir-poll",
      "dir-maint-on",
      "dir-maint-off",
      "dir-draining",
      "dir-running",
      "dir-replay",
      "dir-target-pause",
      "dir-target-replay",
    ]) {
      await admin.del(keys.dedup(id));
    }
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

  it("writes no control keys when control is off", async () => {
    const stream = makeStream("control-off");
    const instance = broker();
    instance.subscribe(stream, () => {}, { blockMs: 50, claimIdleMs: 50 });
    await instance.start();
    try {
      expect(instance.control).toBeUndefined();
      expect(Number(await admin.exists(keys.stateGlobal()))).toBe(0);
      expect(Number(await admin.exists(keys.nodes()))).toBe(0);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("removes the node heartbeat from Redis when the broker stops", async () => {
    const instance = broker(valkeyControl("stop-node"));
    await instance.start();
    try {
      expect(Number(await admin.exists(keys.node("stop-node")))).toBe(1);
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
    expect(Number(await admin.exists(keys.node("stop-node")))).toBe(0);
    const members = (await admin.zRangeByScore(keys.nodes(), "-inf", "+inf")) as string[];
    expect(members).not.toContain("stop-node");
  });

  it("acks a stream-scoped directive with that subscription's state", async () => {
    const stream = makeStream("control-target");
    const worker = broker(valkeyControl("worker-1"));
    const subscriber = worker.subscribe(stream, () => {}, { blockMs: 50, claimIdleMs: 50 });
    await worker.start();
    try {
      const control = worker.control;
      expect(control).toBeDefined();
      if (!control) {
        throw new Error("worker has no control plane");
      }
      const target = { stream: stream.name, group: "g" };
      const pause = await control.apply({
        directive_id: "dir-target-pause",
        cmd: "SET_STATE",
        scope: "stream",
        target,
        params: { state: "PAUSED" },
      });
      expect((pause.current_state as { state: string }).state).toBe("PAUSED");
      await waitUntil(() => worker.control?.desired(subscriber).state === "PAUSED");

      // The node is still RUNNING globally; only this subscription is paused.
      const replay = await control.apply({
        directive_id: "dir-target-replay",
        cmd: "EXECUTE_REPLAY",
        scope: "global",
        target,
        params: { count: 1 },
      });
      expect(replay.status).toBe("APPLIED");
      expect((replay.current_state as { state: string }).state).toBe("PAUSED");

      const duplicate = await control.apply({
        directive_id: "dir-target-pause",
        cmd: "SET_STATE",
        scope: "stream",
        target,
        params: { state: "PAUSED" },
      });
      expect(duplicate.status).toBe("DUPLICATE");
      expect((duplicate.current_state as { state: string }).state).toBe("PAUSED");
    } finally {
      await worker.stop({ timeoutMs: 5000 });
    }
  });

  it("captures logs and trace records when enabled", async () => {
    const stream = makeStream<{ n: number }>("observability");
    let messageId: string | null = null;
    let traceId: string | null = null;
    let seen = false;
    const worker = broker(
      new Control({
        mode: "valkey",
        nodeId: "observability-worker",
        heartbeatInterval: 0.5,
        refreshInterval: 0.5,
        captureLogs: true,
        traceRecords: true,
      }),
    );
    worker.subscribe(
      stream,
      (body, context) => {
        messageId = context.message.id;
        traceId = parseTraceparent(context.message.traceparent)?.traceId ?? null;
        context.log.warn("handled %s", body.n);
        seen = true;
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await worker.start();
    try {
      const control = worker.control;
      if (!control) {
        throw new Error("worker has no control plane");
      }
      expect(control.capabilities()).toEqual({
        inspect_messages: false,
        capture_logs: true,
        trace_records: true,
      });
      await worker.publish(stream, { n: 3 });
      await waitUntil(() => seen && messageId !== null && traceId !== null);
      if (messageId === null || traceId === null) {
        throw new Error("handler did not expose its message");
      }
      cleanup.add(keys.logs(stream, messageId));
      cleanup.add(keys.trace(traceId));
      await waitUntil(async () => {
        const logs = await control.logs(stream.name, messageId as string);
        return Array.isArray(logs.records) && logs.records.length === 1;
      });
      await waitUntil(async () => {
        const trace = await control.trace(traceId as string);
        return Array.isArray(trace.records) && trace.records.length === 1;
      });
      const logs = await control.logs(stream.name, messageId);
      expect((logs.records as Array<Record<string, unknown>>)[0]?.message).toBe("handled 3");
      const trace = await control.trace(traceId);
      expect((trace.records as Array<Record<string, unknown>>)[0]?.outcome).toBe("ok");
    } finally {
      await worker.stop({ timeoutMs: 5000 });
    }
  });

  it("applies state, concurrency and polling directives", async () => {
    const stream = makeStream<{ n: number }>("control");
    const handled: number[] = [];
    const worker = broker(valkeyControl("worker-1"));
    const adminBroker = broker(valkeyControl("admin-1"));
    const subscriber = worker.subscribe(
      stream,
      (body) => {
        handled.push(body.n);
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await worker.start();
    await adminBroker.start();
    try {
      const adminControl = adminBroker.control;
      expect(adminControl).toBeDefined();
      if (!adminControl) {
        throw new Error("admin broker has no control plane");
      }

      const pause = await adminControl.apply({
        directive_id: "dir-pause",
        cmd: "SET_STATE",
        scope: "global",
        params: { state: "PAUSED" },
      });
      expect(pause.status).toBe("APPLIED");
      await waitUntil(() => worker.control?.desired(subscriber).state === "PAUSED");
      await settle(250);
      await worker.publish(stream, { n: 1 });
      await settle(200);
      expect(handled).toEqual([]);

      const resume = await adminControl.apply({
        directive_id: "dir-resume",
        cmd: "SET_STATE",
        scope: "global",
        params: { state: "RUNNING" },
      });
      expect(resume.status).toBe("APPLIED");
      await waitUntil(() => worker.control?.desired(subscriber).state === "RUNNING");
      await waitUntil(() => handled.length === 1);
      expect(handled).toEqual([1]);

      const concurrency = await adminControl.apply({
        directive_id: "dir-concurrency",
        cmd: "SET_CONCURRENCY",
        scope: "global",
        params: { concurrency: 2 },
      });
      expect(concurrency.status).toBe("APPLIED");
      await waitUntil(() => subscriber.laneCount === 2);

      const polling = await adminControl.apply({
        directive_id: "dir-poll",
        cmd: "SET_POLL_CONFIG",
        scope: "global",
        params: { block_ms: 100, batch_size: 3 },
      });
      expect(polling.status).toBe("APPLIED");
      await waitUntil(() => {
        const desired = worker.control?.desired(subscriber);
        return desired?.blockMs === 100 && desired.batchSize === 3;
      });

      const maintenanceOn = await adminControl.apply({
        directive_id: "dir-maint-on",
        cmd: "MAINTENANCE_ON",
        scope: "global",
      });
      expect(maintenanceOn.status).toBe("APPLIED");
      await waitUntil(() => worker.control?.desired(subscriber).state === "MAINTENANCE");
      const maintenanceOff = await adminControl.apply({
        directive_id: "dir-maint-off",
        cmd: "MAINTENANCE_OFF",
        scope: "global",
      });
      expect(maintenanceOff.status).toBe("APPLIED");
      await waitUntil(() => worker.control?.desired(subscriber).state === "RUNNING");

      const duplicate = await adminControl.apply({
        directive_id: "dir-resume",
        cmd: "SET_STATE",
        scope: "global",
        params: { state: "PAUSED" },
      });
      expect(duplicate.status).toBe("DUPLICATE");

      const draining = await adminControl.apply({
        directive_id: "dir-draining",
        cmd: "SET_STATE",
        scope: "global",
        params: { state: "DRAINING" },
      });
      expect(draining.status).toBe("APPLIED");
      await waitUntil(() => subscriber.laneCount === 0, 5000);
      const running = await adminControl.apply({
        directive_id: "dir-running",
        cmd: "SET_STATE",
        scope: "global",
        params: { state: "RUNNING" },
      });
      expect(running.status).toBe("APPLIED");
      await waitUntil(() => subscriber.laneCount === 2, 5000);

      await waitUntil(async () => (await adminControl.nodes()).includes("worker-1"));
      expect((await adminControl.nodes()).sort()).toEqual(["admin-1", "worker-1"]);
      const telemetry = await worker.control?.telemetry();
      if (telemetry === undefined) {
        throw new Error("worker has no control plane");
      }
      const streams = telemetry.streams as Array<Record<string, unknown>>;
      expect(streams).toHaveLength(1);
      expect(streams[0]?.stream_key).toBe(keys.stream(stream));

      const actionStream = makeStream("control-action");
      await admin.xAdd(keys.dlq(actionStream), "*", { data: "{}" });
      const replay = await adminControl.apply({
        directive_id: "dir-replay",
        cmd: "EXECUTE_REPLAY",
        scope: "global",
        target: { stream: actionStream.name, group: "g" },
        params: { count: 1 },
      });
      expect(replay.status).toBe("APPLIED");
      expect(Number(await admin.xLen(keys.stream(actionStream)))).toBe(1);
      expect(Number(await admin.xLen(keys.dlq(actionStream)))).toBe(0);
    } finally {
      await worker.stop({ timeoutMs: 5000 });
      await adminBroker.stop({ timeoutMs: 5000 });
    }
  });
});
