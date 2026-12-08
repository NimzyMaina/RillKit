/** The small node-redis adapter: client creation, reply normalisation and cluster helpers. */
import { Buffer } from "node:buffer";

import { createClient as createNodeClient, createCluster as createNodeCluster } from "redis";
import { ConfigurationError } from "./exceptions.js";
import { keySlot } from "./keys.js";
import type { Settings } from "./settings.js";

export interface StreamEntry {
  id: string;
  fields: Record<string, string>;
}

export interface ReadGroupStream {
  name: string;
  entries: StreamEntry[];
}

export interface PendingEntry {
  id: string;
  consumer: string;
  millisecondsSinceLastDelivery: number;
  deliveriesCounter: number;
}

export interface XAddOptions {
  TRIM?: {
    strategy: "MAXLEN";
    strategyModifier?: "~";
    threshold: number;
  };
}

export interface RedisMultiLike {
  xAdd(
    key: string,
    id: string,
    fields: Record<string, string>,
    options?: XAddOptions,
  ): RedisMultiLike;
  xAck(key: string, group: string, id: string): RedisMultiLike;
  xDel(key: string, id: string | string[]): RedisMultiLike;
  set(key: string, value: string, options?: { EX?: number }): RedisMultiLike;
  hSet(key: string, value: Record<string, string>): RedisMultiLike;
  exec(): Promise<unknown>;
  execAsPipeline(): Promise<unknown>;
}

/**
 * The commands rillkit uses. This is deliberately a small structural interface, not node-redis's
 * full client type: the SDK stays testable and a future client adapter has a defined surface.
 */
export interface RedisLike {
  isOpen?: boolean;
  on?(event: "error", listener: (error: unknown) => void): void;
  connect(): Promise<unknown>;
  quit(): Promise<unknown>;
  disconnect(): void;
  duplicate(): RedisLike;
  /** node-redis cluster clients: the connection that owns a key's slot. */
  getNodeClientForKey?(key: string): Promise<RedisLike>;
  ping(): Promise<unknown>;

  xAdd(
    key: string,
    id: string,
    fields: Record<string, string>,
    options?: XAddOptions,
  ): Promise<string>;
  xReadGroup(
    group: string,
    consumer: string,
    streams: Array<{ key: string; id: string }>,
    options?: { COUNT?: number; BLOCK?: number },
  ): Promise<unknown>;
  xGroupCreate(
    key: string,
    group: string,
    id: string,
    options?: { MKSTREAM?: boolean },
  ): Promise<unknown>;
  xAck(key: string, group: string, id: string): Promise<unknown>;
  xPendingRange(
    key: string,
    group: string,
    start: string,
    end: string,
    count: number,
    options?: { IDLE?: number },
  ): Promise<unknown>;
  xClaim(
    key: string,
    group: string,
    consumer: string,
    minIdleTime: number,
    ids: string[],
  ): Promise<unknown>;
  xRange(key: string, start: string, end: string, options?: { COUNT?: number }): Promise<unknown>;
  xRevRange(
    key: string,
    end: string,
    start: string,
    options?: { COUNT?: number },
  ): Promise<unknown>;
  xDel(key: string, id: string | string[]): Promise<unknown>;
  xLen(key: string): Promise<unknown>;
  xGroupSetId(key: string, group: string, id: string): Promise<unknown>;
  xInfoGroups(key: string): Promise<unknown>;

  zAdd(
    key: string,
    members: { score: number; value: string } | Array<{ score: number; value: string }>,
  ): Promise<unknown>;
  zRem(key: string, member: string): Promise<unknown>;
  zRemRangeByScore(key: string, min: string | number, max: string | number): Promise<unknown>;
  zRangeByScore(key: string, min: string | number, max: string | number): Promise<unknown>;

  set(key: string, value: string, options?: { EX?: number; NX?: boolean }): Promise<unknown>;
  exists(key: string): Promise<unknown>;
  del(key: string | string[]): Promise<unknown>;
  expire(key: string, seconds: number): Promise<unknown>;
  hGetAll(key: string): Promise<unknown>;
  hSet(key: string, value: Record<string, string>): Promise<unknown>;
  publish(channel: string, message: string): Promise<unknown>;
  sPublish?(channel: string, message: string): Promise<unknown>;
  subscribe?(
    channels: string | string[],
    listener: (message: string, channel: string) => void,
  ): Promise<unknown>;
  sSubscribe?(
    channels: string | string[],
    listener: (message: string, channel: string) => void,
  ): Promise<unknown>;
  watch?(key: string): Promise<unknown>;
  unwatch?(): Promise<unknown>;

  multi(): RedisMultiLike;
}

export function toText(value: unknown): string {
  if (typeof value === "string") {
    return value;
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value).toString("utf8");
  }
  if (value === null || value === undefined) {
    return "";
  }
  return String(value);
}

function toNumber(value: unknown): number {
  return typeof value === "number" ? value : Number(toText(value));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseFields(value: unknown): Record<string, string> {
  const fields: Record<string, string> = {};
  if (value instanceof Map) {
    for (const [key, item] of value) {
      fields[toText(key)] = toText(item);
    }
    return fields;
  }
  if (Array.isArray(value)) {
    for (let index = 0; index + 1 < value.length; index += 2) {
      fields[toText(value[index])] = toText(value[index + 1]);
    }
    return fields;
  }
  if (isRecord(value)) {
    for (const [key, item] of Object.entries(value)) {
      fields[key] = toText(item);
    }
  }
  return fields;
}

function entryFrom(value: unknown): StreamEntry | null {
  if (Array.isArray(value)) {
    const id = toText(value[0]);
    if (!id || value[1] === null || value[1] === undefined) {
      return null;
    }
    return { id, fields: parseFields(value[1]) };
  }
  if (!isRecord(value)) {
    return null;
  }
  const id = toText(value.id);
  if (!id || value.message === null || value.message === undefined) {
    return null;
  }
  return { id, fields: parseFields(value.message) };
}

export function parseReadGroupReply(reply: unknown): ReadGroupStream[] {
  if (!Array.isArray(reply)) {
    return [];
  }
  const streams: ReadGroupStream[] = [];
  for (const value of reply) {
    if (!isRecord(value)) {
      continue;
    }
    const messages = Array.isArray(value.messages) ? value.messages : [];
    const entries: StreamEntry[] = [];
    for (const message of messages) {
      const entry = entryFrom(message);
      if (entry !== null) {
        entries.push(entry);
      }
    }
    streams.push({ name: toText(value.name), entries });
  }
  return streams;
}

export function parsePendingReply(reply: unknown): PendingEntry[] {
  if (!Array.isArray(reply)) {
    return [];
  }
  const pending: PendingEntry[] = [];
  for (const value of reply) {
    if (!isRecord(value)) {
      continue;
    }
    pending.push({
      id: toText(value.id),
      consumer: toText(value.consumer),
      millisecondsSinceLastDelivery: toNumber(value.millisecondsSinceLastDelivery),
      deliveriesCounter: toNumber(value.deliveriesCounter),
    });
  }
  return pending;
}

export function parseClaimReply(reply: unknown): Array<StreamEntry | null> {
  if (!Array.isArray(reply)) {
    return [];
  }
  return reply.map(entryFrom);
}

export function parseRangeReply(reply: unknown): StreamEntry[] {
  if (!Array.isArray(reply)) {
    return [];
  }
  const entries: StreamEntry[] = [];
  for (const value of reply) {
    const entry = entryFrom(value);
    if (entry !== null) {
      entries.push(entry);
    }
  }
  return entries;
}

export function parseStringArray(reply: unknown): string[] {
  if (!Array.isArray(reply)) {
    return [];
  }
  return reply.map(toText);
}

export function isCluster(client: RedisLike): boolean {
  return (
    "slots" in client ||
    typeof (client as { getNodeFromSlot?: unknown }).getNodeFromSlot === "function"
  );
}

export function duplicateClient(client: RedisLike): RedisLike {
  return client.duplicate();
}

export function sameSlot(...keys: string[]): boolean {
  return new Set(keys.map((key) => keySlot(key))).size === 1;
}

export function trimOptions(
  maxlen: number | undefined,
  approximate: boolean,
): XAddOptions | undefined {
  if (maxlen === undefined) {
    return undefined;
  }
  return {
    TRIM: {
      strategy: "MAXLEN",
      ...(approximate ? { strategyModifier: "~" } : {}),
      threshold: maxlen,
    },
  };
}

/**
 * Refuse a destination that exists as another type before a DLQ transaction. `MULTI` runs every
 * command even when one fails, so without this check a failed `XADD` would still let the paired
 * `XACK`/`XDEL` run and lose the entry. `XLEN` is the type probe because it is already in the
 * tenant ACL's `+@stream` rule: it returns 0 for a missing key and raises `WRONGTYPE` otherwise.
 */
async function requireStreamDestination(
  client: RedisLike,
  key: string,
  action: string,
): Promise<void> {
  try {
    await client.xLen(key);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    if (/WRONGTYPE/i.test(message)) {
      throw new ConfigurationError(`cannot ${action}: ${key} exists but is not a stream`);
    }
    throw error;
  }
}

/** Move one entry to the DLQ, atomically when the keys share a slot. */
export async function moveToDlq(
  client: RedisLike,
  streamKey: string,
  group: string,
  id: string,
  dlqKey: string,
  fields: Record<string, string>,
): Promise<void> {
  // Dead-lettering is exceptional, so one extra read is cheap next to losing the message.
  await requireStreamDestination(client, dlqKey, `move message ${id} to ${dlqKey}`);
  if (!isCluster(client) || sameSlot(streamKey, dlqKey)) {
    const transaction = client.multi();
    transaction.xAdd(dlqKey, "*", fields);
    transaction.xAck(streamKey, group, id);
    await transaction.exec();
    return;
  }
  await client.xAdd(dlqKey, "*", fields);
  await client.xAck(streamKey, group, id);
}

/** Move one DLQ entry back to the stream, atomically when the keys share a slot. */
export async function replayFromDlq(
  client: RedisLike,
  streamKey: string,
  dlqKey: string,
  id: string,
  fields: Record<string, string>,
): Promise<void> {
  await requireStreamDestination(client, streamKey, `replay ${id} to ${streamKey}`);
  if (!isCluster(client) || sameSlot(streamKey, dlqKey)) {
    const transaction = client.multi();
    transaction.xAdd(streamKey, "*", fields);
    transaction.xDel(dlqKey, id);
    await transaction.exec();
    return;
  }
  await client.xAdd(streamKey, "*", fields);
  await client.xDel(dlqKey, id);
}

function urlHasCredentials(value: string): boolean {
  try {
    const url = new URL(value);
    if (url.username || url.password) {
      return true;
    }
    for (const key of url.searchParams.keys()) {
      if (key.toLowerCase() === "username" || key.toLowerCase() === "password") {
        return true;
      }
    }
  } catch {
    return false;
  }
  return false;
}

function credentialsFromUrl(value: string | null): {
  username?: string;
  password?: string;
} {
  if (!value) {
    return {};
  }
  try {
    const url = new URL(value);
    const credentials: { username?: string; password?: string } = {};
    if (url.username) {
      credentials.username = decodeURIComponent(url.username);
    }
    if (url.password) {
      credentials.password = decodeURIComponent(url.password);
    }
    return credentials;
  } catch {
    return {};
  }
}

function clusterRootNodes(settings: Settings): Array<{ url: string }> {
  const nodes = settings.clusterNodes.map(([host, port]) => `redis://${host}:${port}`);
  if (settings.url) {
    nodes.unshift(settings.url);
  }
  if (nodes.length === 0) {
    nodes.push(`redis://${settings.host}:${settings.port}`);
  }
  return nodes.map((url) => ({ url }));
}

/** Build the node-redis client a `Settings` describes. */
export function createClient(settings: Settings): RedisLike {
  const urlCredentials = credentialsFromUrl(settings.url);
  const username = settings.username ?? urlCredentials.username;
  const password = settings.password ?? urlCredentials.password;
  const hasUrlCredentials = settings.url !== null && urlHasCredentials(settings.url);

  if (settings.mode === "cluster") {
    const defaults: {
      disableClientInfo: boolean;
      username?: string;
      password?: string;
      socket?: { tls: boolean };
    } = { disableClientInfo: true };
    if (username !== undefined) {
      defaults.username = username;
    }
    if (password !== undefined) {
      defaults.password = password;
    }
    if (settings.ssl) {
      defaults.socket = { tls: true };
    }
    return createNodeCluster({
      rootNodes: clusterRootNodes(settings),
      defaults,
    }) as unknown as RedisLike;
  }

  const options: {
    url?: string;
    database: number;
    disableClientInfo: boolean;
    username?: string;
    password?: string;
    socket?: { host: string; port: number; tls?: true };
  } = {
    database: settings.db,
    disableClientInfo: true,
  };
  if (settings.url) {
    options.url = settings.url;
    if (!hasUrlCredentials) {
      if (username !== undefined) {
        options.username = username;
      }
      if (password !== undefined) {
        options.password = password;
      }
    }
  } else {
    options.socket = settings.ssl
      ? { host: settings.host, port: settings.port, tls: true }
      : { host: settings.host, port: settings.port };
    if (username !== undefined) {
      options.username = username;
    }
    if (password !== undefined) {
      options.password = password;
    }
  }
  return createNodeClient(options) as unknown as RedisLike;
}
