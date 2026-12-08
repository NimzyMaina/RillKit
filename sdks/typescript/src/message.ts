import type { RedisLike } from "./clients.js";
import { DecodeError } from "./exceptions.js";
import type { Stream } from "./stream.js";

const MISSING = Symbol("missing-body");

/** One stream entry as seen by a handler or middleware. */
export class Message<T = unknown> {
  readonly id: string;
  readonly stream: Stream<T>;
  readonly raw: Readonly<Record<string, string>>;
  readonly deliveries: number;
  readonly consumer: string;
  readonly key: string;

  acked = false;
  nacked = false;
  rejected = false;
  rejectReason: string | undefined;
  error: unknown;
  /** W3C traceparent of the span handling this message, set by `TraceContext`. */
  traceparent: string | undefined;

  private readonly client: RedisLike;
  private bodyValue: T | typeof MISSING = MISSING;

  constructor(
    id: string,
    stream: Stream<T>,
    raw: Record<string, string>,
    deliveries: number,
    consumer: string,
    client: RedisLike,
    key: string,
  ) {
    this.id = id;
    this.stream = stream;
    this.raw = raw;
    this.deliveries = deliveries;
    this.consumer = consumer;
    this.client = client;
    this.key = key;
  }

  /** The decoded body. Throws `DecodeError` when `data` is missing or invalid. */
  get body(): T {
    if (this.bodyValue === MISSING) {
      const data = this.raw.data;
      if (data === undefined) {
        throw new DecodeError("entry has no 'data' field");
      }
      this.bodyValue = this.stream.codec.decode(data);
    }
    return this.bodyValue;
  }

  /** Acknowledge the message. It is removed from the pending list and never redelivered. */
  async ack(): Promise<void> {
    if (this.acked) {
      return;
    }
    if (!this.stream.group) {
      throw new Error("cannot acknowledge a message on a stream without a group");
    }
    await this.client.xAck(this.key, this.stream.group, this.id);
    this.acked = true;
    this.nacked = false;
  }

  /** Leave the message pending so it is retried, or DLQ'd once retries run out. */
  nack(): void {
    if (!this.acked) {
      this.nacked = true;
    }
  }

  /** Skip the remaining retries: the message goes to the DLQ as soon as the handler finishes. */
  reject(reason?: string): void {
    this.rejected = true;
    this.rejectReason = reason;
    this.nacked = false;
  }

  toString(): string {
    return `Message(id=${JSON.stringify(this.id)}, stream=${JSON.stringify(this.stream.name)}, deliveries=${this.deliveries})`;
  }
}
