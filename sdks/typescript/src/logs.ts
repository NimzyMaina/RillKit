/** Opt-in per-message log capture (spec/control-plane.md 2.2). */
import { AsyncLocalStorage } from "node:async_hooks";
import { format } from "node:util";

import type { Broker } from "./broker.js";
import { parseRangeReply } from "./clients.js";
import type { Logger } from "./logger.js";
import type { Message } from "./message.js";
import type { Middleware } from "./middleware.js";
import { asStream, type StreamLike } from "./stream.js";

export const LOG_MAX_RECORDS = 1000;

export interface LogRecord {
  ts: string;
  level: string;
  logger: string;
  message: string;
}

interface CaptureStore {
  records: LogRecord[];
}

const storage = new AsyncLocalStorage<CaptureStore>();

/** A logger that copies handler logs into the active LogCapture store. */
export function captureLogger(base: Logger): Logger {
  const write = (level: string, message: string, args: unknown[]): void => {
    const store = storage.getStore();
    if (store !== undefined && store.records.length < LOG_MAX_RECORDS) {
      store.records.push({
        ts: new Date().toISOString(),
        level,
        logger: "app",
        message: format(message, ...args),
      });
    }
    const method = base[level as keyof Logger];
    method(message, ...args);
  };
  return {
    debug: (message, ...args) => write("debug", message, args),
    info: (message, ...args) => write("info", message, args),
    warn: (message, ...args) => write("warn", message, args),
    error: (message, ...args) => write("error", message, args),
  };
}

export interface LogCaptureOptions {
  ttl?: number;
  maxRecords?: number;
  redact?: (record: LogRecord) => LogRecord;
}

/**
 * Captures logs written through the handler's context logger into the message's log key.
 * Capturing is opt-in because handler logs often contain message data.
 */
export class LogCapture implements Middleware {
  broker?: Broker;
  private readonly ttl: number;
  private readonly maxRecords: number;
  private readonly redact: (record: LogRecord) => LogRecord;

  constructor(options: LogCaptureOptions = {}) {
    this.ttl = options.ttl ?? 24 * 3600;
    this.maxRecords = Math.max(1, Math.min(LOG_MAX_RECORDS, options.maxRecords ?? LOG_MAX_RECORDS));
    this.redact = options.redact ?? ((record) => record);
  }

  onReceive(): void {
    storage.enterWith({ records: [] });
  }

  async afterProcessed(message: Message): Promise<void> {
    if (!this.broker) {
      return;
    }
    const store = storage.getStore();
    if (store === undefined || store.records.length === 0) {
      return;
    }
    const records = store.records.slice(0, this.maxRecords).map((record) => this.redact(record));
    const key = this.broker.keys.logs(message.stream, message.id);
    for (const record of records) {
      await this.broker.client.xAdd(key, "*", {
        ts: record.ts,
        level: record.level,
        logger: record.logger,
        message: record.message,
      });
    }
    await this.broker.client.expire(key, this.ttl);
  }
}

/** Read one message's captured logs, oldest first. */
export async function readLogs(
  broker: Broker,
  stream: StreamLike,
  msgId: string,
): Promise<LogRecord[]> {
  const key = broker.keys.logs(asStream(stream), msgId);
  const rows = parseRangeReply(
    await broker.client.xRange(key, "-", "+", { COUNT: LOG_MAX_RECORDS }),
  );
  return rows.map((entry) => ({
    ts: entry.fields.ts ?? "",
    level: entry.fields.level ?? "",
    logger: entry.fields.logger ?? "",
    message: entry.fields.message ?? "",
  }));
}
