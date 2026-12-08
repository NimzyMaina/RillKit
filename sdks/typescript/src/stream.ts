import { type Codec, JsonCodec, type Schema } from "./codec.js";

/** A logical stream name plus the settings both producers and consumers should agree on. */
export interface StreamOptions<T = unknown> {
  /** Consumer group. Only consumers need one; `subscribe` can also take `group`. */
  group?: string;
  /** Custom DLQ name. Defaults to `<name>-dlq`. */
  dlq?: string;
  /** Maximum stream length sent to `XADD` when publishing. */
  maxlen?: number;
  /** Defaults to `JsonCodec`. */
  codec?: Codec<T>;
  /** Optional Standard Schema validator applied to the decoded body before the handler. */
  schema?: Schema<T>;
}

export class Stream<T = unknown> {
  readonly name: string;
  readonly group: string | undefined;
  readonly dlq: string | undefined;
  readonly maxlen: number | undefined;
  readonly codec: Codec<T>;
  readonly schema: Schema<T> | undefined;

  constructor(name: string, options: StreamOptions<T> = {}) {
    this.name = name;
    this.group = options.group;
    this.dlq = options.dlq;
    this.maxlen = options.maxlen;
    this.codec = options.codec ?? new JsonCodec<T>();
    this.schema = options.schema;
  }

  get dlqName(): string {
    return this.dlq ?? `${this.name}-dlq`;
  }
}

export type StreamLike<T = unknown> = string | Stream<T>;

export function asStream<T = unknown>(stream: StreamLike<T>): Stream<T> {
  return typeof stream === "string" ? new Stream<T>(stream) : stream;
}
