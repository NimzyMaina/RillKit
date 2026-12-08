import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { type WebSocket, WebSocketServer } from "ws";
import type { RedisLike } from "../../src/clients.js";
import { Broker, Control, type KeyBuilder, type Logger, Settings } from "../../src/index.js";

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

interface Frame {
  [key: string]: unknown;
}

class Inbox {
  private readonly frames: Frame[] = [];
  private readonly waiters: Array<(frame: Frame) => void> = [];

  constructor(socket: WebSocket) {
    socket.on("message", (data) => {
      const frame = JSON.parse(data.toString()) as Frame;
      const waiter = this.waiters.shift();
      if (waiter !== undefined) {
        waiter(frame);
      } else {
        this.frames.push(frame);
      }
    });
  }

  async next(timeoutMs = 5000): Promise<Frame> {
    const frame = this.frames.shift();
    if (frame !== undefined) {
      return frame;
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error("timed out waiting for a Relay frame")),
        timeoutMs,
      );
      this.waiters.push((value) => {
        clearTimeout(timer);
        resolve(value);
      });
    });
  }

  async type(name: string, timeoutMs = 5000): Promise<Frame> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const frame = await this.next(Math.max(1, deadline - Date.now()));
      if (frame.type === name) {
        return frame;
      }
    }
    throw new Error(`no ${name} frame`);
  }
}

integration("Relay integration", () => {
  let settings: Settings;
  let keys: KeyBuilder;
  let admin: RedisLike;
  let server: WebSocketServer | undefined;
  let broker: Broker | undefined;

  beforeAll(async () => {
    if (MODE === "cluster") {
      if (CLUSTER_NODES === undefined) {
        throw new Error("RILLKIT_TEST_CLUSTER_NODES is required");
      }
      settings = new Settings({
        mode: "cluster",
        clusterNodes: CLUSTER_NODES.split(","),
        keyLayout: "hashtag",
      });
    } else {
      if (REDIS_URL === undefined) {
        throw new Error("REDIS_URL is required");
      }
      settings = new Settings({ url: REDIS_URL });
    }
    keys = settings.keyBuilder();
    admin = settings.client();
    await admin.connect();
  });

  afterEach(async () => {
    await broker?.stop({ timeoutMs: 2000 });
    broker = undefined;
    server?.close();
    server = undefined;
    for (const key of [
      keys.stateGlobal(),
      keys.nodes(),
      keys.stateNode("relay-node"),
      keys.stateNode("relay-node-2"),
    ]) {
      await admin.del(key);
    }
  });

  afterAll(async () => {
    server?.close();
    await admin.quit();
  });

  it("handshakes, reports telemetry and answers Relay frames", async () => {
    server = new WebSocketServer({ port: 0 });
    await once(server, "listening");
    const address = server.address();
    if (address === null || typeof address === "string") {
      throw new Error("the fake Relay has no TCP port");
    }

    const connection = new Promise<{ socket: WebSocket; inbox: Inbox }>((resolve) => {
      server?.once("connection", (socket) => {
        resolve({ socket, inbox: new Inbox(socket) });
      });
    });

    broker = new Broker({
      settings,
      logger,
      control: new Control({
        mode: "relay",
        url: `ws://127.0.0.1:${address.port}`,
        apiKey: "test-key",
        nodeId: "relay-node",
        heartbeatInterval: 0.5,
        refreshInterval: 0.5,
        inspectMessages: true,
      }),
    });
    await broker.start();
    const { socket, inbox } = await connection;

    const hello = await inbox.next();
    expect(hello).toMatchObject({
      type: "HELLO",
      protocol_version: 1,
      node_id: "relay-node",
      sdk: { language: "typescript" },
      capabilities: {
        inspect_messages: true,
        capture_logs: false,
        trace_records: false,
      },
    });

    socket.send(
      JSON.stringify({
        type: "WELCOME",
        protocol_version: 1,
        tenant_id: "t-test",
        telemetry_interval_sec: 0.2,
      }),
    );

    const telemetry = await inbox.type("TELEMETRY_REPORT");
    expect(telemetry.node_id).toBe("relay-node");
    expect(telemetry.keys).toEqual(
      MODE === "cluster"
        ? { layout: "hashtag", prefix: "rk", tenant: null }
        : { layout: "plain", prefix: null, tenant: null },
    );

    const directiveId = `relay-${randomUUID()}`;
    socket.send(
      JSON.stringify({
        type: "DIRECTIVE",
        directive_id: directiveId,
        cmd: "SET_STATE",
        scope: "global",
        params: { state: "PAUSED" },
      }),
    );
    const ack = await inbox.type("DIRECTIVE_ACK");
    expect(ack).toMatchObject({
      type: "DIRECTIVE_ACK",
      directive_id: directiveId,
      node_id: "relay-node",
      status: "APPLIED",
      current_state: { state: "PAUSED" },
    });

    socket.send(
      JSON.stringify({
        type: "LOGS_REQUEST",
        request_id: "logs-1",
        stream: "orders",
        msg_id: "1-0",
      }),
    );
    const logs = await inbox.type("LOGS_RESPONSE");
    expect(logs).toMatchObject({ type: "LOGS_RESPONSE", request_id: "logs-1", records: [] });

    socket.send(
      JSON.stringify({
        type: "TRACE_REQUEST",
        request_id: "trace-1",
        trace_id: "4bf92f3577b34da6a3ce929d0e0e4736",
      }),
    );
    const trace = await inbox.type("TRACE_RESPONSE");
    expect(trace).toMatchObject({
      type: "TRACE_RESPONSE",
      request_id: "trace-1",
      trace_id: "4bf92f3577b34da6a3ce929d0e0e4736",
      records: [],
    });

    socket.send(
      JSON.stringify({
        type: "MESSAGES_REQUEST",
        request_id: "messages-1",
        stream: "orders",
        group: "billing",
        count: 10,
      }),
    );
    const messages = await inbox.type("MESSAGES_RESPONSE");
    expect(messages).toMatchObject({
      type: "MESSAGES_RESPONSE",
      request_id: "messages-1",
      messages: [],
      total: 0,
      payloads: true,
    });
  });

  it("reconnects after the control plane closes the socket", async () => {
    server = new WebSocketServer({ port: 0 });
    await once(server, "listening");
    const address = server.address();
    if (address === null || typeof address === "string") {
      throw new Error("the fake Relay has no TCP port");
    }
    const connections: Array<{ socket: WebSocket; inbox: Inbox }> = [];
    const waiters: Array<(value: { socket: WebSocket; inbox: Inbox }) => void> = [];
    server.on("connection", (socket) => {
      const value = { socket, inbox: new Inbox(socket) };
      const waiter = waiters.shift();
      if (waiter !== undefined) {
        waiter(value);
      } else {
        connections.push(value);
      }
    });
    const nextConnection = (): Promise<{ socket: WebSocket; inbox: Inbox }> => {
      const value = connections.shift();
      if (value !== undefined) {
        return Promise.resolve(value);
      }
      return new Promise((resolve) => waiters.push(resolve));
    };

    broker = new Broker({
      settings,
      logger,
      control: new Control({
        mode: "relay",
        url: `ws://127.0.0.1:${address.port}`,
        apiKey: "test-key",
        nodeId: "relay-node-2",
        heartbeatInterval: 0.5,
        refreshInterval: 0.5,
      }),
    });
    await broker.start();

    const first = await nextConnection();
    await first.inbox.next();
    first.socket.send(
      JSON.stringify({
        type: "WELCOME",
        protocol_version: 1,
        tenant_id: "t-test",
        telemetry_interval_sec: 0.2,
      }),
    );
    await first.inbox.type("TELEMETRY_REPORT");
    first.socket.close();

    const second = await nextConnection();
    await second.inbox.next();
    expect(second.socket.readyState).toBe(second.socket.OPEN);
  });
});
