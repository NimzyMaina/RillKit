import type { Broker } from "./broker.js";
import { AckMessage } from "./exceptions.js";
import type { Message } from "./message.js";
import type { Stream } from "./stream.js";

/** What a publish middleware receives. Mutate it to change what is published. */
export interface PublishCommand<T = unknown> {
  stream: Stream<T>;
  body: T;
  maxlen: number | undefined;
  approximate: boolean;
  /** Extra fields written next to `data`, for example `traceparent`. */
  headers: Record<string, string>;
}

/** Subclass or implement the hooks you need. Instances are shared by every message. */
export interface Middleware {
  broker?: Broker;

  /** Called first for every delivered message, before decoding. */
  onReceive?(msg: Message): void | Promise<void>;

  /** Wrap the handler call. Raise `AckMessage`/`NackMessage` to short-circuit. */
  consumeScope?(next: () => Promise<void>, msg: Message): void | Promise<void>;

  /** Wrap every publish, including handler return values. */
  publishScope?<T>(
    next: (cmd: PublishCommand<T>) => Promise<string>,
    cmd: PublishCommand<T>,
  ): string | Promise<string>;

  /** Always called last. `error` is the handler error, if any. */
  afterProcessed?(msg: Message, error: unknown): void | Promise<void>;
}

/**
 * Skip messages whose idempotency key was already processed successfully.
 *
 * Streams deliver at least once, so a crash after the handler finished but before the ack
 * means a redelivery. The marker is stored with `ttl` seconds once the handler returns.
 */
export class Idempotent implements Middleware {
  broker?: Broker;

  constructor(
    private readonly key: (msg: Message) => string,
    private readonly ttl = 7 * 24 * 3600,
    private readonly prefix?: string,
  ) {}

  private redisKey(message: Message): string {
    if (!this.broker) {
      throw new Error("Idempotent middleware is not attached to a broker");
    }
    if (this.prefix !== undefined) {
      return `${this.prefix}${message.stream.name}:${this.key(message)}`;
    }
    return this.broker.keys.idempotency(message.stream, this.key(message));
  }

  async consumeScope(next: () => Promise<void>, message: Message): Promise<void> {
    if (!this.broker) {
      throw new Error("Idempotent middleware is not attached to a broker");
    }
    const key = this.redisKey(message);
    if (Number(await this.broker.client.exists(key)) > 0) {
      throw new AckMessage("already processed");
    }
    await next();
    await this.broker.client.set(key, message.id, { EX: this.ttl });
  }
}
