import { randomUUID } from "node:crypto";

import { createClient, createCluster } from "redis";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";

import { Broker, Control, HashTagKeys, type Logger, Settings, Stream } from "../../src/index.js";

// The tenant rule includes sharded Pub/Sub commands, so this suite needs Redis 7+ or Valkey 8.
// The data-plane suite still runs on Redis 6.2.
const REDIS_URL = process.env.REDIS_URL;
const MODE = process.env.RILLKIT_TEST_MODE ?? "standalone";
const CLUSTER_NODES = process.env.RILLKIT_TEST_CLUSTER_NODES;
const enabled = MODE === "cluster" ? CLUSTER_NODES !== undefined : REDIS_URL !== undefined;
const integration = enabled ? describe : describe.skip;

const PREFIX = "acl";

interface AclAdmin {
  aclSetUser(user: string, ...rules: string[]): Promise<unknown>;
  aclDelUser(user: string): Promise<unknown>;
  xAdd(key: string, id: string, fields: Record<string, string>): Promise<unknown>;
  xLen(key: string): Promise<unknown>;
  del(key: string): Promise<unknown>;
  quit(): Promise<unknown>;
}

const users: string[] = [];
const cleanup = new Set<string>();
let admin: AclAdmin;

function tenantRule(tenant: string, password: string): string[] {
  const scope = `${PREFIX}:{${tenant}:*`;
  return [
    "on",
    `>${password}`,
    "resetkeys",
    "resetchannels",
    `~${scope}`,
    `&${scope}`,
    "-@all",
    "+@connection",
    "+@stream",
    "+@string",
    "+@hash",
    "+@sortedset",
    "+@transaction",
    "+del",
    "+exists",
    "+expire",
    "+ssubscribe",
    "+sunsubscribe",
    "+spublish",
    "+subscribe",
    "+unsubscribe",
    "+publish",
    "+cluster|slots",
    "+cluster|shards",
    "+cluster|nodes",
    "+readonly",
    "+readwrite",
  ];
}

async function waitUntil(
  predicate: () => boolean | Promise<boolean>,
  timeoutMs = 15_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() >= deadline) {
      throw new Error(`condition was not met within ${timeoutMs} ms`);
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

async function createAdmin(): Promise<AclAdmin> {
  if (MODE === "cluster") {
    if (CLUSTER_NODES === undefined) {
      throw new Error("RILLKIT_TEST_CLUSTER_NODES is required for cluster tests");
    }
    const cluster = createCluster({
      rootNodes: CLUSTER_NODES.split(",").map((node) => ({
        url: node.includes("://") ? node : `redis://${node}`,
      })),
      defaults: { disableClientInfo: true },
    });
    await cluster.connect();
    const nodes = [...cluster.masters, ...cluster.replicas];
    return {
      async aclSetUser(user, ...rules) {
        await Promise.all(
          nodes.map(async (node) => {
            const client = await cluster.nodeClient(node);
            await client.aclSetUser(user, rules);
          }),
        );
      },
      async aclDelUser(user) {
        await Promise.all(
          nodes.map(async (node) => {
            const client = await cluster.nodeClient(node);
            await client.aclDelUser(user);
          }),
        );
      },
      xAdd: (key, id, fields) => cluster.xAdd(key, id, fields),
      xLen: (key) => cluster.xLen(key),
      del: (key) => cluster.del(key),
      quit: () => cluster.quit(),
    };
  }
  if (REDIS_URL === undefined) {
    throw new Error("REDIS_URL is required for standalone tests");
  }
  const client = createClient({ url: REDIS_URL, disableClientInfo: true });
  await client.connect();
  return {
    aclSetUser: (user, ...rules) => client.aclSetUser(user, rules),
    aclDelUser: (user) => client.aclDelUser(user),
    xAdd: (key, id, fields) => client.xAdd(key, id, fields),
    xLen: (key) => client.xLen(key),
    del: (key) => client.del(key),
    quit: () => client.quit(),
  };
}

function workerSettings(user: string, password: string, tenant: string): Settings {
  if (MODE === "cluster") {
    if (CLUSTER_NODES === undefined) {
      throw new Error("RILLKIT_TEST_CLUSTER_NODES is required for cluster tests");
    }
    return new Settings({
      mode: "cluster",
      clusterNodes: CLUSTER_NODES.split(","),
      username: user,
      password,
      keyPrefix: PREFIX,
      tenant,
    });
  }
  if (REDIS_URL === undefined) {
    throw new Error("REDIS_URL is required for standalone tests");
  }
  return new Settings({
    url: REDIS_URL,
    username: user,
    password,
    keyPrefix: PREFIX,
    tenant,
  });
}

async function makeTenant(): Promise<{
  tenant: string;
  user: string;
  password: string;
}> {
  const tenant = `t-${randomUUID().slice(0, 8)}`;
  const user = `rk-${tenant}-${randomUUID().slice(0, 6)}`;
  const password = randomUUID();
  await admin.aclSetUser(user, ...tenantRule(tenant, password));
  users.push(user);
  return { tenant, user, password };
}

integration("tenant ACL integration", () => {
  beforeAll(async () => {
    admin = await createAdmin();
  });

  afterEach(async () => {
    for (const key of cleanup) {
      await admin.del(key);
    }
    cleanup.clear();
    for (const user of users.splice(0)) {
      await admin.aclDelUser(user);
    }
  });

  afterAll(async () => {
    await admin.quit();
  });

  it("runs a full worker as a tenant ACL user", async () => {
    const { tenant, user, password } = await makeTenant();
    const settings = workerSettings(user, password, tenant);
    const keys = new HashTagKeys({ prefix: PREFIX, tenant });
    const orders = new Stream<{ rid: string; fail?: boolean }>("orders", { group: "billing" });
    const streamKey = keys.stream(orders);
    const dlqKey = keys.dlq(orders);
    const registryKey = keys.consumers(orders, "billing");
    cleanup.add(streamKey);
    cleanup.add(dlqKey);
    cleanup.add(registryKey);

    const handled: string[] = [];
    const attempts: string[] = [];
    const messages: string[] = [];
    const logger: Logger = {
      debug: () => {},
      info: () => {},
      warn: (message) => messages.push(message),
      error: (message) => messages.push(message),
    };

    const worker = new Broker({ settings, logger });
    worker.subscribe(
      orders,
      (order) => {
        attempts.push(order.rid);
        if (order.fail) {
          throw new Error("bad order");
        }
        handled.push(order.rid);
      },
      { consumer: "worker-7", maxRetries: 1, claimIdleMs: 50, blockMs: 50 },
    );

    await worker.start();
    try {
      await worker.publish(orders, { rid: "a" });
      await worker.publish(orders, { rid: "b", fail: true });
      await waitUntil(async () => Number(await admin.xLen(dlqKey)) === 1);
      await waitUntil(
        () => handled.length === 1 && attempts.filter((rid) => rid === "b").length === 2,
      );
      expect(handled).toEqual(["a"]);
      expect(await worker.activeWorkers(orders)).toEqual(["worker-7"]);
    } finally {
      await worker.stop({ timeoutMs: 5000 });
    }

    const permissionProblems = messages.filter((message) => /noperm|permission/i.test(message));
    expect(permissionProblems).toEqual([]);

    const replayer = new Broker({ settings, logger });
    await replayer.start();
    try {
      expect(await replayer.replayDlq(orders)).toBe(1);
      expect(await replayer.activeWorkers(orders)).toEqual([]);
    } finally {
      await replayer.stop({ timeoutMs: 5000 });
    }
  });

  it("runs a managed worker as a tenant ACL user", async () => {
    const { tenant, user, password } = await makeTenant();
    const settings = workerSettings(user, password, tenant);
    const keys = new HashTagKeys({ prefix: PREFIX, tenant });
    const orders = new Stream("orders", { group: "billing" });
    const streamKey = keys.stream(orders);
    const dlqKey = keys.dlq(orders);
    const registryKey = keys.consumers(orders, "billing");
    const globalState = keys.stateGlobal();
    const nodeState = keys.stateNode("acl-worker");
    const adminState = keys.stateNode("acl-admin");
    const nodes = keys.nodes();
    const dedup = keys.dedup("acl-concurrency");
    for (const key of [
      streamKey,
      dlqKey,
      registryKey,
      globalState,
      nodeState,
      adminState,
      nodes,
      dedup,
    ]) {
      cleanup.add(key);
    }

    const messages: string[] = [];
    const logger: Logger = {
      debug: () => {},
      info: () => {},
      warn: (message) => messages.push(message),
      error: (message) => messages.push(message),
    };
    const control = (nodeId: string): Control =>
      new Control({
        mode: "valkey",
        nodeId,
        heartbeatInterval: 0.5,
        refreshInterval: 0.5,
      });
    const worker = new Broker({ settings, logger, control: control("acl-worker") });
    const adminBroker = new Broker({ settings, logger, control: control("acl-admin") });
    const subscriber = worker.subscribe(orders, () => {}, { blockMs: 50, claimIdleMs: 50 });

    await worker.start();
    await adminBroker.start();
    try {
      const adminControl = adminBroker.control;
      expect(adminControl).toBeDefined();
      if (!adminControl) {
        throw new Error("admin broker has no control plane");
      }
      const ack = await adminControl.apply({
        directive_id: "acl-concurrency",
        cmd: "SET_CONCURRENCY",
        scope: "global",
        params: { concurrency: 2 },
      });
      expect(ack.status).toBe("APPLIED");
      await waitUntil(() => subscriber.laneCount === 2);
      expect(await worker.control?.nodes()).toContain("acl-worker");
    } finally {
      await worker.stop({ timeoutMs: 5000 });
      await adminBroker.stop({ timeoutMs: 5000 });
    }
    expect(messages.filter((message) => /noperm|permission/i.test(message))).toEqual([]);
  });

  it("cannot read another tenant's keys", async () => {
    const first = await makeTenant();
    const second = await makeTenant();
    const other = new HashTagKeys({ prefix: PREFIX, tenant: second.tenant });
    const secret = other.stream(new Stream("payroll"));
    cleanup.add(secret);
    await admin.xAdd(secret, "*", { data: "{}" });

    const client = workerSettings(first.user, first.password, first.tenant).client();
    await client.connect();
    try {
      await expect(client.xLen(secret)).rejects.toThrow(/noperm|permission/i);
    } finally {
      await client.quit();
    }
  });
});
