/**
 * Live checks for the node-redis behaviours the SDK depends on.
 *
 * Run against a throwaway server:
 *   REDIS_URL=redis://localhost:6390/0 node scripts/client-spike.mjs
 *
 * The script uses unique keys and deletes them at the end. It is a development aid, not part of
 * the SDK's public surface.
 */
import { randomUUID } from "node:crypto";
import { createClient } from "redis";

const url = process.env.REDIS_URL ?? "redis://localhost:6390/0";
const run = randomUUID().replaceAll("-", "").slice(0, 12);
const client = createClient({ url, disableClientInfo: true });
client.on("error", (error) => console.error("redis error:", error.message));

const output = { url, run, server: null, checks: {} };

function record(name, value) {
  output.checks[name] = value;
  console.log(`${name}: ${JSON.stringify(value)}`);
}

async function pending(stream, group) {
  return client.xPendingRange(stream, group, "-", "+", 10, { IDLE: 0 });
}

async function trimmedPending(stream, group) {
  const messageId = await client.xAdd(stream, "*", { data: '{"n":1}' });
  await client.xGroupCreate(stream, group, "0", { MKSTREAM: true });
  await client.xReadGroup(group, "consumer-a", [{ key: stream, id: ">" }], { COUNT: 1 });
  const pendingBefore = await pending(stream, group);
  await client.xDel(stream, messageId);
  const pendingAfterDelete = await pending(stream, group);
  const rangeAfterDelete = await client.xRange(stream, messageId, messageId);
  return { messageId, pendingBefore, pendingAfterDelete, rangeAfterDelete };
}

async function claimTrimmed(stream, group) {
  const trimmed = await trimmedPending(stream, group);
  const claimed = await client.xClaim(stream, group, "consumer-b", 0, [trimmed.messageId]);
  const pendingAfterClaim = await pending(stream, group);
  return { ...trimmed, claimed, pendingAfterClaim };
}

await client.connect();
try {
  const serverInfo = await client.info("server");
  output.server =
    serverInfo.match(/^redis_version:(.*)$/m)?.[1]?.trim() ??
    serverInfo.match(/^valkey_version:(.*)$/m)?.[1]?.trim() ??
    "unknown";
  const stream = `spike:${run}:orders`;
  const group = `spike-${run}`;

  const firstId = await client.xAdd(
    stream,
    "*",
    { data: '{"n":1}', header: "value" },
    { TRIM: { strategy: "MAXLEN", strategyModifier: "~", threshold: 100 } },
  );
  record("xAddWithTrim", { firstId, type: typeof firstId });

  record("xGroupCreate", await client.xGroupCreate(stream, group, "0", { MKSTREAM: true }));
  const read = await client.xReadGroup(group, "consumer-a", [{ key: stream, id: ">" }], {
    COUNT: 10,
    BLOCK: 100,
  });
  record("xReadGroup", read);
  record("xPendingRange", await pending(stream, group));

  const liveId = await client.xAdd(stream, "*", { data: '{"n":2}' });
  await client.xReadGroup(group, "consumer-a", [{ key: stream, id: ">" }], { COUNT: 1 });
  const liveClaim = await client.xClaim(stream, group, "consumer-b", 0, [liveId]);
  record("xClaimLiveEntry", { liveId, liveClaim });

  record("xClaimTrimmedEntry", await claimTrimmed(`spike:${run}:trimmed`, `spike-${run}-trimmed`));
  const trimmedJustId = await trimmedPending(
    `spike:${run}:trimmed-justid`,
    `spike-${run}-trimmed-justid`,
  );
  const claimedJustId = await client.xClaimJustId(
    `spike:${run}:trimmed-justid`,
    `spike-${run}-trimmed-justid`,
    "consumer-b",
    0,
    [trimmedJustId.messageId],
  );
  record("xClaimJustIdTrimmedEntry", {
    ...trimmedJustId,
    claimedJustId,
    pendingAfterClaim: await pending(`spike:${run}:trimmed-justid`, `spike-${run}-trimmed-justid`),
  });

  const tag = `spike-${run}`;
  const dedupKey = `spike:{${tag}}:dedup`;
  const stateKey = `spike:{${tag}}:state`;
  await client.watch(dedupKey);
  const transaction = client.multi();
  transaction.set(dedupKey, "1", { EX: 60 });
  transaction.hSet(stateKey, { state: "PAUSED" });
  record("watchMultiSameSlot", {
    exec: await transaction.exec(),
    dedupKey,
    stateKey,
  });
  await client.unwatch();

  const pipelineA = `spike:${run}:pipeline-a`;
  const pipelineB = `spike:${run}:pipeline-b`;
  const pipeline = client.multi();
  pipeline.set(pipelineA, "1");
  pipeline.set(pipelineB, "2");
  record("execAsPipelineCrossSlot", {
    result: await pipeline.execAsPipeline(),
    pipelineA,
    pipelineB,
  });

  const duplicate = client.duplicate();
  duplicate.on("error", () => {});
  await duplicate.connect();
  record("duplicate", { ping: await duplicate.ping() });
  await duplicate.quit();

  const emptyStream = `spike:${run}:empty`;
  const emptyGroup = `spike-${run}-empty`;
  await client.xGroupCreate(emptyStream, emptyGroup, "0", { MKSTREAM: true });

  const aborting = client.duplicate();
  aborting.on("error", () => {});
  await aborting.connect();
  const controller = new AbortController();
  const abortStarted = performance.now();
  const abortPromise = aborting
    .withAbortSignal(controller.signal)
    .xReadGroup(emptyGroup, "blocked", [{ key: emptyStream, id: ">" }], {
      BLOCK: 5000,
      COUNT: 1,
    })
    .then(
      (value) => ({ value }),
      (error) => ({ error: error?.message ?? String(error) }),
    );
  setTimeout(() => controller.abort(), 200);
  const abortResult = await abortPromise;
  record("abortSignalBlockingRead", {
    elapsedMs: Math.round(performance.now() - abortStarted),
    result: abortResult,
  });
  await aborting.quit();

  const disconnecting = client.duplicate();
  disconnecting.on("error", () => {});
  await disconnecting.connect();
  const disconnectStarted = performance.now();
  const disconnectPromise = disconnecting
    .xReadGroup(emptyGroup, "blocked", [{ key: emptyStream, id: ">" }], {
      BLOCK: 5000,
      COUNT: 1,
    })
    .then(
      (value) => ({ value }),
      (error) => ({ error: error?.message ?? String(error) }),
    );
  setTimeout(() => disconnecting.disconnect(), 200);
  const disconnectResult = await disconnectPromise;
  record("disconnectBlockingRead", {
    elapsedMs: Math.round(performance.now() - disconnectStarted),
    result: disconnectResult,
  });

  const keys = await client.keys(`spike:*${run}*`);
  if (keys.length > 0) {
    await client.del(keys);
  }
  record("cleanup", { keys });
} finally {
  await client.quit();
}

console.log(JSON.stringify(output, null, 2));
