import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { parseRangeReply, type RedisLike } from "../../src/clients.js";
import { Broker, type KeyBuilder, type Logger, Settings, Stream } from "../../src/index.js";

const here = dirname(fileURLToPath(import.meta.url));
const pythonProject = resolve(here, "../../../python");
const pythonScript = resolve(here, "python_worker.py");

const REDIS_URL = process.env.REDIS_URL;
const MODE = process.env.RILLKIT_TEST_MODE ?? "standalone";
const CLUSTER_NODES = process.env.RILLKIT_TEST_CLUSTER_NODES;
const enabled =
  process.env.RILLKIT_INTEROP === "1" &&
  (MODE === "cluster" ? CLUSTER_NODES !== undefined : REDIS_URL !== undefined);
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
  return stream;
}

function broker(): Broker {
  return new Broker({ settings, logger });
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

interface PythonResult {
  stdout: string;
  stderr: string;
}

function runPython(extra: Record<string, string>): Promise<PythonResult> {
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    ...extra,
    PYTHONUNBUFFERED: "1",
  };
  delete env.RILLKIT_CONFIG;
  delete env.RILLKIT_CONTROL;
  delete env.RILLKIT_KEY_LAYOUT;
  delete env.RILLKIT_KEY_PREFIX;
  delete env.RILLKIT_TENANT;
  if (MODE === "cluster") {
    env.RILLKIT_MODE = "cluster";
    env.RILLKIT_CLUSTER_NODES = CLUSTER_NODES;
    delete env.REDIS_URL;
    delete env.RILLKIT_URL;
  } else {
    env.REDIS_URL = REDIS_URL;
    env.RILLKIT_URL = REDIS_URL;
    delete env.RILLKIT_MODE;
    delete env.RILLKIT_CLUSTER_NODES;
  }

  return new Promise((resolveResult, reject) => {
    const child = spawn("uv", ["run", "--project", pythonProject, "python", pythonScript], {
      env,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`python interop timed out\nstdout:\n${stdout}\nstderr:\n${stderr}`));
    }, 60_000);
    child.stdout.on("data", (chunk: Buffer) => {
      stdout += chunk.toString();
    });
    child.stderr.on("data", (chunk: Buffer) => {
      stderr += chunk.toString();
    });
    child.on("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on("exit", (code) => {
      clearTimeout(timer);
      if (code === 0) {
        resolveResult({ stdout, stderr });
      } else {
        reject(
          new Error(`python interop exited with ${code}\nstdout:\n${stdout}\nstderr:\n${stderr}`),
        );
      }
    });
  });
}

function lastJson(stdout: string): Record<string, unknown> {
  const lines = stdout.trim().split(/\r?\n/).reverse();
  for (const line of lines) {
    try {
      const value = JSON.parse(line) as unknown;
      if (typeof value === "object" && value !== null && !Array.isArray(value)) {
        return value as Record<string, unknown>;
      }
    } catch {
      // Keep looking for the worker's JSON line.
    }
  }
  throw new Error(`no JSON object in python output:\n${stdout}`);
}

async function publish<T>(stream: Stream<T>, body: T): Promise<string> {
  const instance = broker();
  await instance.start();
  try {
    return await instance.publish(stream, body);
  } finally {
    await instance.stop({ timeoutMs: 2000 });
  }
}

integration("Python interoperability", () => {
  beforeAll(async () => {
    if (MODE === "cluster") {
      if (CLUSTER_NODES === undefined) {
        throw new Error("RILLKIT_TEST_CLUSTER_NODES is required for cluster interop");
      }
      settings = new Settings({
        mode: "cluster",
        clusterNodes: CLUSTER_NODES.split(","),
        keyLayout: "hashtag",
      });
    } else {
      if (REDIS_URL === undefined) {
        throw new Error("REDIS_URL is required for interop tests");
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

  it("publishes in TypeScript and consumes in Python", async () => {
    const stream = makeStream<{ id: number }>("node-to-python");
    const id = await publish(stream, { id: 7 });
    const result = await runPython({
      MODE: "consume",
      STREAM: stream.name,
      GROUP: "g",
      CONSUMER: "python-consumer",
    });
    const parsed = lastJson(result.stdout);
    expect(parsed.id).toBe(id);
    expect(parsed.body).toEqual({ id: 7 });
  });

  it("publishes in Python and consumes in TypeScript", async () => {
    const stream = makeStream<{ from: string }>("python-to-node");
    const seen: unknown[] = [];
    const instance = broker();
    instance.subscribe(
      stream,
      (body) => {
        seen.push(body);
      },
      { blockMs: 50, claimIdleMs: 50 },
    );
    await instance.start();
    try {
      const result = await runPython({
        MODE: "produce",
        STREAM: stream.name,
        BODY: JSON.stringify({ from: "python" }),
      });
      expect(lastJson(result.stdout).id).toBeTypeOf("string");
      await waitUntil(() => seen.length === 1);
      expect(seen[0]).toEqual({ from: "python" });
    } finally {
      await instance.stop({ timeoutMs: 2000 });
    }
  });

  it("writes a DLQ entry in Python, replays it in TypeScript, and consumes the replay in Python", async () => {
    const stream = makeStream<{ fail: boolean }>("interop-dlq");
    const id = await publish(stream, { fail: true });

    await runPython({
      MODE: "consume",
      STREAM: stream.name,
      GROUP: "g",
      CONSUMER: "python-failing",
      FAIL: "1",
      MAX_RETRIES: "0",
    });

    const dlqKey = keys.dlq(stream);
    const dlqEntries = parseRangeReply(await admin.xRange(dlqKey, "-", "+"));
    expect(dlqEntries).toHaveLength(1);
    const dlqEntry = dlqEntries[0];
    expect(dlqEntry?.fields["x-original-id"]).toBe(id);
    expect(dlqEntry?.fields["x-stream"]).toBe(stream.name);
    expect(dlqEntry?.fields["x-group"]).toBe("g");
    expect(dlqEntry?.fields["x-error"]).toContain("interop fail");

    const replayer = broker();
    await replayer.start();
    try {
      const [moved, missing] = await replayer.replayDlqEntries(stream, [dlqEntry?.id as string], {
        [dlqEntry?.id as string]: '{"fixed":true}',
      });
      expect(moved).toBe(1);
      expect(missing).toEqual([]);
    } finally {
      await replayer.stop({ timeoutMs: 2000 });
    }

    const result = await runPython({
      MODE: "consume",
      STREAM: stream.name,
      GROUP: "g",
      CONSUMER: "python-fixed",
    });
    expect(lastJson(result.stdout).body).toEqual({ fixed: true });
  });
});
