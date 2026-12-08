/** Where a logical stream and its DLQ, heartbeats and control keys live: the physical key names. */
import { Buffer } from "node:buffer";

import { ConfigurationError } from "./exceptions.js";
import type { Stream } from "./stream.js";

const HEARTBEAT_PREFIX = "rillkit:workers:";
const IDEMPOTENCY_PREFIX = "rillkit:done:";
const CONSUMERS_PREFIX = "rillkit:consumers:";
const CONTROL_PREFIX = "rillkit:";

const TAG_ENCODE: Readonly<Record<string, string>> = {
  "%": "%25",
  "{": "%7B",
  "}": "%7D",
  ":": "%3A",
};

/** Percent-encode `%` and `:` so a stream name never runs into the group name after it. */
export function escapePlain(text: string): string {
  return text.replace(/[%:]/g, (character) => TAG_ENCODE[character] ?? character);
}

/** Percent-encode the characters that would end or split a hash tag. */
function escapeTag(text: string, colon = false): string {
  return text.replace(
    colon ? /[%{}:]/g : /[%{}]/g,
    (character) => TAG_ENCODE[character] ?? character,
  );
}

export type Layout = "plain" | "hashtag" | "custom";

export interface KeysDescriptor {
  layout: Layout;
  prefix: string | null;
  tenant: string | null;
}

/** Maps a `Stream` to every physical key rillkit uses for it. Subclass to choose your own layout. */
export abstract class KeyBuilder {
  abstract stream(stream: Stream): string;

  abstract dlq(stream: Stream): string;

  abstract heartbeatPrefix(stream: Stream, group: string): string;

  heartbeat(stream: Stream, group: string, consumer: string): string {
    return `${this.heartbeatPrefix(stream, group)}${consumer}`;
  }

  idempotency(stream: Stream, key: string): string {
    return `${IDEMPOTENCY_PREFIX}${stream.name}:${key}`;
  }

  consumers(stream: Stream, group: string): string {
    return `${CONSUMERS_PREFIX}${escapePlain(stream.name)}:${group}`;
  }

  protected control(suffix: string): string {
    return `${CONTROL_PREFIX}${suffix}`;
  }

  /** HASH: the desired state of every worker in the namespace. */
  stateGlobal(): string {
    return this.control("state:global");
  }

  /** HASH: the desired state of the workers of `stream` in `group`. */
  stateStream(stream: Stream, group: string): string {
    return this.control(`state:stream:${escapePlain(stream.name)}:${group}`);
  }

  /** HASH: the desired state of one node (worker process). */
  stateNode(nodeId: string): string {
    return this.control(`state:node:${nodeId}`);
  }

  /** STRING with a TTL: set once a directive has been applied, so it is applied once. */
  dedup(directiveId: string): string {
    return this.control(`dedup:${directiveId}`);
  }

  /** HASH with a TTL: a node's heartbeat and reported state. */
  node(nodeId: string): string {
    return this.control(`nodes:${nodeId}`);
  }

  /** ZSET: node id -> heartbeat expiry (ms). Lists nodes without `SCAN`. */
  nodes(): string {
    return this.control("nodes");
  }

  /** Pub/Sub channel that wakes every node of the namespace. */
  broadcastChannel(): string {
    return this.control("ctl:broadcast");
  }

  /** Pub/Sub channel that wakes one node. */
  nodeChannel(nodeId: string): string {
    return this.control(`ctl:node:${nodeId}`);
  }

  /** STREAM with a TTL: log records captured while handling one message. */
  logs(stream: Stream, msgId: string): string {
    return this.control(`logs:${escapePlain(stream.name)}:${msgId}`);
  }

  /** STREAM with a TTL: one entry per handler attempt of a trace. */
  trace(traceId: string): string {
    return this.control(`trace:${traceId}`);
  }

  /** STRING: set while producers to `stream` are cordoned (maintenance). */
  cordon(stream: Stream): string {
    return this.control(`cordon:${escapePlain(stream.name)}`);
  }

  /** STREAM: messages published to `stream` while it was cordoned, in order. */
  cordonBuffer(stream: Stream): string {
    return `${this.cordon(stream)}:buffer`;
  }

  /** The `keys` descriptor reported to the control plane: layout, prefix and tenant. */
  describe(): KeysDescriptor {
    return { layout: "custom", prefix: null, tenant: null };
  }
}

/** The stream name is the key; the DLQ is `<name>-dlq` or the custom name. rillkit's original layout. */
export class PlainKeys extends KeyBuilder {
  override stream(stream: Stream): string {
    return stream.name;
  }

  override dlq(stream: Stream): string {
    return stream.dlqName;
  }

  override heartbeatPrefix(stream: Stream, group: string): string {
    return `${HEARTBEAT_PREFIX}${stream.name}:${group}:`;
  }

  override describe(): KeysDescriptor {
    return { layout: "plain", prefix: null, tenant: null };
  }

  override toString(): string {
    return "PlainKeys()";
  }
}

export interface HashTagKeysOptions {
  prefix?: string;
  tenant?: string | null;
}

/**
 * Keys that share one hash tag per stream, so they live in one cluster slot:
 *
 *     rk:{orders}:stream
 *     rk:{orders}:dlq
 *     rk:{orders}:workers:<group>:<consumer>
 *     rk:{:}:state:global
 *
 * `tenant` adds an opaque id inside the tag so tenants' keys never collide. It is for placement
 * and naming only, not access control.
 */
export class HashTagKeys extends KeyBuilder {
  readonly prefix: string;
  readonly tenant: string | null;

  constructor(options: HashTagKeysOptions = {}) {
    super();
    const prefix = options.prefix ?? "rk";
    const tenant = options.tenant ?? null;
    if (prefix.includes("{") || prefix.includes("}")) {
      throw new ConfigurationError("the key prefix cannot contain '{' or '}'");
    }
    if (tenant !== null && tenant.length === 0) {
      throw new ConfigurationError("tenant must be a non-empty string or null");
    }
    this.prefix = prefix;
    this.tenant = tenant;
  }

  tag(stream: Stream): string {
    if (!stream.name) {
      throw new ConfigurationError("hash-tagged keys need a non-empty stream name");
    }
    let name = escapeTag(stream.name, true);
    if (this.tenant !== null) {
      name = `${escapeTag(this.tenant, true)}:${name}`;
    }
    return `{${name}}`;
  }

  private base(stream: Stream): string {
    return this.prefix ? `${this.prefix}:${this.tag(stream)}` : this.tag(stream);
  }

  override stream(stream: Stream): string {
    return `${this.base(stream)}:stream`;
  }

  override dlq(stream: Stream): string {
    const base = `${this.base(stream)}:dlq`;
    return stream.dlq === undefined ? base : `${base}:${stream.dlq}`;
  }

  override heartbeatPrefix(stream: Stream, group: string): string {
    return `${this.base(stream)}:workers:${group}:`;
  }

  override idempotency(stream: Stream, key: string): string {
    return `${this.base(stream)}:done:${key}`;
  }

  override consumers(stream: Stream, group: string): string {
    return `${this.base(stream)}:consumers:${group}`;
  }

  /** `{<tenant>:}`, or `{:}` without a tenant. No stream tag can equal it. */
  controlTag(): string {
    const tenant = this.tenant === null ? "" : escapeTag(this.tenant, true);
    return `{${tenant}:}`;
  }

  protected override control(suffix: string): string {
    const tag = this.controlTag();
    return this.prefix ? `${this.prefix}:${tag}:${suffix}` : `${tag}:${suffix}`;
  }

  override stateStream(stream: Stream, group: string): string {
    if (!stream.name) {
      throw new ConfigurationError("hash-tagged keys need a non-empty stream name");
    }
    return this.control(`state:stream:${escapeTag(stream.name, true)}:${group}`);
  }

  override logs(stream: Stream, msgId: string): string {
    return `${this.base(stream)}:logs:${msgId}`;
  }

  override cordon(stream: Stream): string {
    return `${this.base(stream)}:cordon`;
  }

  override describe(): KeysDescriptor {
    return { layout: "hashtag", prefix: this.prefix, tenant: this.tenant };
  }

  override toString(): string {
    return `HashTagKeys(prefix=${JSON.stringify(this.prefix)}, tenant=${JSON.stringify(this.tenant)})`;
  }
}

export const KEY_LAYOUTS = ["plain", "hashtag"] as const;
export type KeyLayout = (typeof KEY_LAYOUTS)[number];

export function keyBuilder(layout: string): KeyBuilder {
  if (layout === "plain") {
    return new PlainKeys();
  }
  if (layout === "hashtag") {
    return new HashTagKeys();
  }
  throw new ConfigurationError(
    `unknown key_layout ${JSON.stringify(layout)}, expected one of ${KEY_LAYOUTS.join(", ")}`,
  );
}

const CRC16_TABLE = new Uint16Array(256);
for (let index = 0; index < 256; index += 1) {
  let crc = index << 8;
  for (let bit = 0; bit < 8; bit += 1) {
    crc = (crc & 0x8000) !== 0 ? ((crc << 1) ^ 0x1021) & 0xffff : (crc << 1) & 0xffff;
  }
  CRC16_TABLE[index] = crc;
}

/** CRC16-CCITT (XMODEM), the checksum Redis Cluster uses. */
export function crc16(data: string | Uint8Array): number {
  const bytes = typeof data === "string" ? Buffer.from(data, "utf8") : data;
  let crc = 0;
  for (const byte of bytes) {
    crc = ((crc << 8) ^ (CRC16_TABLE[((crc >>> 8) ^ byte) & 0xff] ?? 0)) & 0xffff;
  }
  return crc;
}

/** The Redis Cluster hash slot of a key, using the `{...}` hash tag when present. */
export function keySlot(key: string): number {
  const start = key.indexOf("{");
  if (start !== -1) {
    const end = key.indexOf("}", start + 1);
    if (end !== -1 && end !== start + 1) {
      return crc16(key.slice(start + 1, end)) % 16384;
    }
  }
  return crc16(key) % 16384;
}
