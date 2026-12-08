/**
 * Live checks for the node-redis cluster behaviours the SDK depends on.
 *
 * Start a throwaway cluster with `scripts/test-cluster.sh redis 7101`, then:
 *   REDIS_CLUSTER_NODES=127.0.0.1:7101 node scripts/cluster-spike.mjs
 */
import { randomUUID } from "node:crypto";
import { createCluster } from "redis";

const node = process.env.REDIS_CLUSTER_NODES ?? "127.0.0.1:7101";
const cluster = createCluster({
  rootNodes: [{ url: `redis://${node}` }],
  defaults: { disableClientInfo: true },
});
cluster.on("error", (error) => console.error("redis cluster error:", error.message));

const run = randomUUID().replaceAll("-", "").slice(0, 12);
const tag = `spike-${run}`;
const output = { node, run, checks: {} };

function record(name, value) {
  output.checks[name] = value;
  console.log(`${name}: ${JSON.stringify(value)}`);
}

async function capture(promise) {
  try {
    return { value: await promise };
  } catch (error) {
    return { error: error?.message ?? String(error) };
  }
}

await cluster.connect();
try {
  record("api", {
    watch: typeof cluster.watch,
    multi: typeof cluster.multi,
    duplicate: typeof cluster.duplicate,
    sPublish: typeof cluster.sPublish,
    sSubscribe: typeof cluster.sSubscribe,
  });

  const stream = `rk:{${tag}:orders}:stream`;
  const group = `spike-${run}`;
  const id = await cluster.xAdd(stream, "*", { data: '{"n":1}' });
  await cluster.xGroupCreate(stream, group, "0", { MKSTREAM: true });
  record("xReadGroup", {
    id,
    read: await cluster.xReadGroup(group, "consumer-a", [{ key: stream, id: ">" }], {
      COUNT: 1,
    }),
    pending: await cluster.xPendingRange(stream, group, "-", "+", 10, { IDLE: 0 }),
  });

  const trimmedStream = `rk:{${tag}:trimmed}:stream`;
  const trimmedGroup = `spike-${run}-trimmed`;
  const trimmedId = await cluster.xAdd(trimmedStream, "*", { data: '{"n":2}' });
  await cluster.xGroupCreate(trimmedStream, trimmedGroup, "0", { MKSTREAM: true });
  await cluster.xReadGroup(trimmedGroup, "consumer-a", [{ key: trimmedStream, id: ">" }], {
    COUNT: 1,
  });
  await cluster.xDel(trimmedStream, trimmedId);
  const trimmedClaim = await cluster.xClaim(trimmedStream, trimmedGroup, "consumer-b", 0, [
    trimmedId,
  ]);
  record("xClaimTrimmedEntry", {
    id: trimmedId,
    claimed: trimmedClaim,
    pendingAfterClaim: await cluster.xPendingRange(trimmedStream, trimmedGroup, "-", "+", 10, {
      IDLE: 0,
    }),
  });

  const sameSlot = cluster.multi();
  sameSlot.set(`spike:{${tag}}:a`, "1", { EX: 60 });
  sameSlot.hSet(`spike:{${tag}}:b`, { state: "PAUSED" });
  record("multiSameSlot", await capture(sameSlot.exec()));

  const crossSlot = cluster.multi();
  crossSlot.set(`spike:${run}:a`, "1");
  crossSlot.set(`spike:${run}:b`, "2");
  record("multiCrossSlot", await capture(crossSlot.exec()));

  const crossSlotPipeline = cluster.multi();
  crossSlotPipeline.set(`spike:${run}:c`, "3");
  crossSlotPipeline.set(`spike:${run}:d`, "4");
  record("pipelineCrossSlot", await capture(crossSlotPipeline.execAsPipeline()));

  if (typeof cluster.watch === "function") {
    const watched = await capture(async () => {
      await cluster.watch(`spike:{${tag}}:c`);
      const transaction = cluster.multi();
      transaction.set(`spike:{${tag}}:c`, "watched", { EX: 60 });
      const result = await transaction.exec();
      await cluster.unwatch();
      return result;
    });
    record("watchSameSlot", watched);
  } else {
    record("watchSameSlot", { skipped: "cluster.watch is not exposed" });
  }

  const channel = `spike:{${tag}}:ctl`;
  const subscriber = cluster.duplicate();
  subscriber.on("error", () => {});
  await subscriber.connect();
  const messages = [];
  await subscriber.sSubscribe(channel, (message, receivedChannel) => {
    messages.push({ message, channel: receivedChannel });
  });
  const published = await cluster.sPublish(channel, "hello");
  await new Promise((resolve) => setTimeout(resolve, 250));
  record("shardedPubSub", { published, messages });
  await subscriber.sUnsubscribe(channel);
  await subscriber.quit();

  const keys = await cluster.keys(`spike:*${run}*`);
  for (const key of keys) {
    await cluster.del(key);
  }
  record("cleanup", { keys });
} finally {
  await cluster.quit();
}

console.log(JSON.stringify(output, null, 2));
