import type { Broker } from "./broker.js";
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
