/** The outbound Relay connection to rillkit-server (`relay` mode). */
import WebSocket from "ws";

import type { Control } from "../config.js";
import { ConfigurationError } from "../exceptions.js";
import { version } from "../version.js";
import type { ControlPlane } from "./control-plane.js";

const PROTOCOL_VERSION = 1;
const RELAY_PATH = "/relay/v1";
const HANDSHAKE_TIMEOUT_MS = 10_000;
const BACKOFF_START_MS = 1000;
const BACKOFF_MAX_MS = 30_000;

type JsonObject = Record<string, unknown>;

function isRecord(value: unknown): value is JsonObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function text(value: unknown): string {
  return typeof value === "string" ? value : String(value ?? "");
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** The Relay endpoint for a control URL: `https://x` becomes `wss://x/relay/v1`. */
export function relayUrl(value: string): string {
  let parsed: URL;
  try {
    parsed = new URL(value);
  } catch (error) {
    throw new ConfigurationError(
      `invalid control url: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  const scheme =
    parsed.protocol === "https:" ? "wss:" : parsed.protocol === "http:" ? "ws:" : parsed.protocol;
  const path = parsed.pathname === "" || parsed.pathname === "/" ? RELAY_PATH : parsed.pathname;
  return new URL(`${scheme}//${parsed.host}${path}${parsed.search}`).toString();
}

class RelayRefused extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(`${code}: ${message}`);
    this.code = code;
  }
}

class FrameReader {
  private readonly queue: unknown[] = [];
  private waiting:
    | { resolve: (value: unknown) => void; reject: (error: Error) => void; timer: NodeJS.Timeout }
    | undefined;
  private closed: Error | undefined;

  constructor(ws: WebSocket) {
    ws.on("message", (data: unknown) => {
      const value =
        typeof data === "string" ? data : Buffer.isBuffer(data) ? data.toString() : String(data);
      this.push(value);
    });
    ws.on("close", (code: number, reason: Buffer) => {
      this.fail(new Error(`Relay connection closed (${code} ${reason.toString()})`));
    });
    ws.on("error", (error: Error) => this.fail(error));
  }

  private push(value: unknown): void {
    if (this.waiting !== undefined) {
      const waiting = this.waiting;
      this.waiting = undefined;
      clearTimeout(waiting.timer);
      waiting.resolve(value);
      return;
    }
    this.queue.push(value);
  }

  private fail(error: Error): void {
    this.closed = error;
    if (this.waiting !== undefined) {
      const waiting = this.waiting;
      this.waiting = undefined;
      clearTimeout(waiting.timer);
      waiting.reject(error);
    }
  }

  /** The next frame, or null on timeout. Rejects when the connection closes. */
  async next(timeoutMs: number): Promise<unknown | null> {
    if (this.queue.length > 0) {
      return this.queue.shift();
    }
    if (this.closed !== undefined) {
      throw this.closed;
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.waiting = undefined;
        resolve(null);
      }, timeoutMs);
      this.waiting = { resolve, reject, timer };
    });
  }
}

function connect(url: string, apiKey: string): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, {
      headers: { Authorization: `Bearer ${apiKey}` },
      handshakeTimeout: HANDSHAKE_TIMEOUT_MS,
      maxPayload: 4 * 1024 * 1024,
    });
    const onOpen = (): void => {
      cleanup();
      resolve(ws);
    };
    const onError = (error: Error): void => {
      cleanup();
      reject(error);
    };
    const cleanup = (): void => {
      ws.off("open", onOpen);
      ws.off("error", onError);
    };
    ws.once("open", onOpen);
    ws.once("error", onError);
  });
}

export class Relay {
  readonly control: ControlPlane;
  readonly settings: Control;
  readonly url: string;

  private readonly stopController = new AbortController();
  private loopPromise: Promise<void> | undefined;
  private ws: WebSocket | undefined;
  private stopping = false;

  constructor(control: ControlPlane, settings: Control) {
    this.control = control;
    this.settings = settings;
    this.url = relayUrl(settings.url ?? "");
  }

  start(): void {
    if (this.loopPromise !== undefined) {
      return;
    }
    this.loopPromise = this.run();
  }

  async stop(timeoutMs?: number): Promise<void> {
    this.stopping = true;
    this.stopController.abort();
    try {
      this.ws?.close(1000, "worker stopping");
    } catch {
      // The socket is already closing.
    }
    if (this.loopPromise !== undefined) {
      if (timeoutMs === undefined) {
        await this.loopPromise;
      } else {
        await Promise.race([this.loopPromise, sleep(timeoutMs)]);
      }
    }
  }

  private async run(): Promise<void> {
    let backoff = BACKOFF_START_MS;
    while (!this.stopping) {
      try {
        await this.session();
        backoff = BACKOFF_START_MS;
      } catch (error) {
        if (this.stopping) {
          break;
        }
        this.control.broker.logger.warn(
          `Relay connection to ${this.url} failed: ${error instanceof Error ? error.message : String(error)}`,
        );
      } finally {
        this.ws = undefined;
      }
      if (this.stopping) {
        break;
      }
      const wait = backoff * (0.5 + Math.random());
      this.control.broker.logger.info(
        `reconnecting to the control plane in ${(wait / 1000).toFixed(1)} s`,
      );
      await this.wait(wait);
      backoff = Math.min(backoff * 2, BACKOFF_MAX_MS);
    }
  }

  private wait(ms: number): Promise<void> {
    if (this.stopping) {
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

  private async session(): Promise<void> {
    const ws = await connect(this.url, this.settings.apiKey ?? "");
    this.ws = ws;
    const reader = new FrameReader(ws);
    const send = (frame: JsonObject): void => {
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(JSON.stringify(frame));
      }
    };

    send({
      type: "HELLO",
      protocol_version: PROTOCOL_VERSION,
      node_id: this.control.nodeId,
      keys: this.control.keys.describe(),
      sdk: { language: "typescript", version },
      capabilities: this.control.capabilities(),
    });

    const welcome = await reader.next(HANDSHAKE_TIMEOUT_MS);
    if (welcome === null) {
      throw new Error("timed out waiting for WELCOME");
    }
    if (typeof welcome !== "string") {
      throw new Error("the control plane sent a non-text frame");
    }
    const welcomeFrame = JSON.parse(welcome) as unknown;
    if (!isRecord(welcomeFrame)) {
      throw new Error("the control plane sent a non-object frame");
    }
    if (welcomeFrame.type === "ERROR") {
      throw new RelayRefused(text(welcomeFrame.code), text(welcomeFrame.message));
    }
    if (welcomeFrame.type !== "WELCOME") {
      throw new Error(`expected WELCOME, got ${JSON.stringify(welcomeFrame.type)}`);
    }
    const interval = Math.max(0.1, Number(welcomeFrame.telemetry_interval_sec ?? 5));
    this.control.broker.logger.info(
      `connected to the control plane at ${this.url} as ${this.control.nodeId}`,
    );

    let nextReport = 0;
    while (!this.stopping) {
      const now = Date.now();
      if (now >= nextReport) {
        send(await this.control.telemetry());
        nextReport = Date.now() + interval * 1000;
      }
      const raw = await reader.next(Math.max(50, Math.min(1000, nextReport - Date.now())));
      if (raw === null) {
        continue;
      }
      if (typeof raw !== "string") {
        continue;
      }
      let frame: unknown;
      try {
        frame = JSON.parse(raw);
      } catch {
        this.control.broker.logger.warn("ignoring a Relay frame that is not JSON");
        continue;
      }
      if (!isRecord(frame)) {
        continue;
      }
      const kind = frame.type;
      if (kind === "DIRECTIVE") {
        send(await this.control.apply(frame));
      } else if (kind === "LOGS_REQUEST") {
        send(await this.logsResponse(frame));
      } else if (kind === "TRACE_REQUEST") {
        send(await this.traceResponse(frame));
      } else if (kind === "MESSAGES_REQUEST") {
        send(await this.messagesResponse(frame));
      } else if (kind === "ERROR") {
        throw new RelayRefused(text(frame.code), text(frame.message));
      }
      // Unknown frame types are ignored (spec 5.4).
    }
  }

  private async logsResponse(frame: JsonObject): Promise<JsonObject> {
    const requestId = text(frame.request_id);
    try {
      const records = await this.control.logs(text(frame.stream), text(frame.msg_id));
      return { type: "LOGS_RESPONSE", request_id: requestId, ...records };
    } catch (error) {
      return {
        type: "LOGS_RESPONSE",
        request_id: requestId,
        records: [],
        error: error instanceof Error ? error.message : String(error),
      };
    }
  }

  private async traceResponse(frame: JsonObject): Promise<JsonObject> {
    const requestId = text(frame.request_id);
    const traceId = text(frame.trace_id);
    try {
      return {
        type: "TRACE_RESPONSE",
        request_id: requestId,
        ...(await this.control.trace(traceId)),
      };
    } catch (error) {
      return {
        type: "TRACE_RESPONSE",
        request_id: requestId,
        trace_id: traceId,
        records: [],
        error: error instanceof Error ? error.message : String(error),
      };
    }
  }

  private async messagesResponse(frame: JsonObject): Promise<JsonObject> {
    const requestId = text(frame.request_id);
    try {
      const stream = text(frame.stream);
      const group = text(frame.group);
      if (!stream || !group) {
        throw new Error("stream and group are required");
      }
      const source = frame.source === "dlq" ? "dlq" : "stream";
      const count = Number(frame.count ?? 50);
      if (!Number.isInteger(count) || count < 1 || count > 200) {
        throw new Error("count must be between 1 and 200");
      }
      const before = typeof frame.before === "string" ? frame.before : undefined;
      const after = typeof frame.after === "string" ? frame.after : undefined;
      const ids = Array.isArray(frame.ids) ? frame.ids.map(text) : undefined;
      if (before !== undefined && after !== undefined) {
        throw new Error("give before or after, not both");
      }
      return {
        type: "MESSAGES_RESPONSE",
        request_id: requestId,
        ...(await this.control.browse(stream, group, source, before, count, ids, after)),
      };
    } catch (error) {
      return {
        type: "MESSAGES_RESPONSE",
        request_id: requestId,
        messages: [],
        next_before: null,
        more_after: false,
        total: 0,
        payloads: false,
        error: error instanceof Error ? error.message : String(error),
      };
    }
  }
}
