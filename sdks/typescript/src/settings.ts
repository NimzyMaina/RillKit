import { inspect } from "node:util";

import { createClient, type RedisLike } from "./clients.js";
import { configPath, loadConfig } from "./config.js";
import { ConfigurationError } from "./exceptions.js";
import {
  HashTagKeys,
  KEY_LAYOUTS,
  type KeyBuilder,
  type KeyLayout,
  keyBuilder as makeKeyBuilder,
  PlainKeys,
} from "./keys.js";

export const BACKENDS = ["redis", "valkey"] as const;
export type Backend = (typeof BACKENDS)[number];

export const MODES = ["standalone", "cluster"] as const;
export type Mode = (typeof MODES)[number];

export interface SettingsOptions {
  url?: string | null;
  host?: string;
  port?: number;
  db?: number;
  password?: string | null;
  ssl?: boolean;
  backend?: string;
  mode?: string;
  username?: string | null;
  clusterNodes?: Array<string | [string, number]>;
  keyLayout?: string | null;
  tenant?: string | null;
  keyPrefix?: string | null;
}

export interface FromEnvOptions {
  prefix?: string;
  config?: string;
  overrides?: SettingsOptions;
}

const SECRET_WORDS = ["password", "secret", "token", "credential"];

export function redactUrl(value: string): string {
  try {
    const url = new URL(value);
    if (url.password) {
      url.password = "***";
    } else if (url.username) {
      url.username = "***";
    }
    for (const key of [...url.searchParams.keys()]) {
      if (SECRET_WORDS.some((word) => key.toLowerCase().includes(word))) {
        url.searchParams.set(key, "***");
      }
    }
    return url.toString();
  } catch {
    return "<invalid-url>";
  }
}

function parseNode(node: string | [string, number]): [string, number] {
  if (Array.isArray(node)) {
    const port = Number(node[1]);
    if (!node[0] || !Number.isInteger(port) || port < 1 || port > 65_535) {
      throw new ConfigurationError(`cluster node ${JSON.stringify(node)} has an invalid port`);
    }
    return [node[0], port];
  }
  const value = node.trim();
  const separator = value.lastIndexOf(":");
  let host = value;
  let portText = "6379";
  if (separator !== -1) {
    host = value.slice(0, separator).replace(/^\[|\]$/g, "");
    portText = value.slice(separator + 1);
  }
  const port = Number(portText);
  if (!host || !/^\d+$/.test(portText) || port < 1 || port > 65_535) {
    throw new ConfigurationError(`cluster node ${JSON.stringify(node)} is not 'host:port'`);
  }
  return [host, port];
}

function envValue(prefix: string, name: string): string | undefined {
  const current = process.env[`RILLKIT_${name}`];
  if (current) {
    return current;
  }
  return process.env[`${prefix}${name}`];
}

function envInt(value: string | undefined, name: string, fallback: number): number {
  if (value === undefined || value === "") {
    return fallback;
  }
  if (!/^\d+$/.test(value)) {
    throw new ConfigurationError(`${name} must be a non-negative integer`);
  }
  const number = Number(value);
  if (!Number.isSafeInteger(number)) {
    throw new ConfigurationError(`${name} is too large`);
  }
  return number;
}

function envBool(value: string | undefined): boolean {
  return value !== undefined && ["1", "true", "yes", "on"].includes(value.toLowerCase());
}

function fileNumber(value: unknown, name: string, fallback: number): number {
  if (value === undefined || value === null || value === "") {
    return fallback;
  }
  const number = Number(value);
  if (!Number.isInteger(number) || number < 0) {
    throw new ConfigurationError(`${name} must be a non-negative integer`);
  }
  return number;
}

function fileBool(value: unknown): boolean {
  if (typeof value === "boolean") {
    return value;
  }
  return typeof value === "string" && ["1", "true", "yes", "on"].includes(value.toLowerCase());
}

function fileString(value: unknown): string | undefined {
  return typeof value === "string" && value !== "" ? value : undefined;
}

function fileNodes(value: unknown): Array<string | [string, number]> {
  if (Array.isArray(value)) {
    return value as Array<string | [string, number]>;
  }
  if (typeof value === "string") {
    return value
      .split(",")
      .map((node) => node.trim())
      .filter(Boolean);
  }
  return [];
}

export class Settings {
  readonly url: string | null;
  readonly host: string;
  readonly port: number;
  readonly db: number;
  readonly password: string | null;
  readonly ssl: boolean;
  readonly backend: Backend;
  readonly mode: Mode;
  readonly username: string | null;
  readonly clusterNodes: Array<[string, number]>;
  readonly keyLayout: KeyLayout | null;
  readonly tenant: string | null;
  readonly keyPrefix: string | null;

  constructor(options: SettingsOptions = {}) {
    this.url = options.url ?? null;
    this.host = options.host ?? "localhost";
    this.port = options.port ?? 6379;
    this.db = options.db ?? 0;
    this.password = options.password ?? null;
    this.ssl = options.ssl ?? false;
    this.backend = String(options.backend ?? "redis")
      .trim()
      .toLowerCase() as Backend;
    this.mode = String(options.mode ?? "standalone")
      .trim()
      .toLowerCase() as Mode;
    this.username = options.username ?? null;
    this.keyLayout = (options.keyLayout ?? null) as KeyLayout | null;
    this.tenant = options.tenant ?? null;
    this.keyPrefix = options.keyPrefix ?? null;
    this.clusterNodes = (options.clusterNodes ?? []).map(parseNode);

    if (!BACKENDS.includes(this.backend)) {
      throw new ConfigurationError(
        `unknown backend ${JSON.stringify(this.backend)}, expected one of ${BACKENDS.join(", ")}`,
      );
    }
    if (!MODES.includes(this.mode)) {
      throw new ConfigurationError(
        `unknown mode ${JSON.stringify(this.mode)}, expected one of ${MODES.join(", ")}`,
      );
    }
    if (!Number.isInteger(this.port) || this.port < 1 || this.port > 65_535) {
      throw new ConfigurationError("port must be an integer between 1 and 65535");
    }
    if (!Number.isInteger(this.db) || this.db < 0) {
      throw new ConfigurationError("db must be a non-negative integer");
    }
    if (this.keyLayout !== null && !KEY_LAYOUTS.includes(this.keyLayout)) {
      throw new ConfigurationError(
        `unknown key_layout ${JSON.stringify(this.keyLayout)}, expected one of ${KEY_LAYOUTS.join(", ")}`,
      );
    }
    if (this.keyLayout === "plain" && (this.tenant !== null || this.keyPrefix !== null)) {
      const what = this.tenant !== null ? "tenant" : "key_prefix";
      throw new ConfigurationError(
        `${what} needs hash-tagged keys and cannot be combined with key_layout='plain'`,
      );
    }
    if (this.tenant !== null || this.keyPrefix !== null) {
      // Validate the tenant and prefix now rather than on first use.
      new HashTagKeys({ prefix: this.keyPrefix ?? "rk", tenant: this.tenant });
    }
    if (this.mode === "cluster" && this.db !== 0) {
      throw new ConfigurationError("cluster mode only has database 0");
    }
    if (this.url !== null) {
      let parsed: URL;
      try {
        parsed = new URL(this.url);
      } catch (error) {
        throw new ConfigurationError(
          `invalid redis url: ${error instanceof Error ? error.message : String(error)}`,
        );
      }
      if (parsed.protocol !== "redis:" && parsed.protocol !== "rediss:") {
        throw new ConfigurationError("the redis url must use redis:// or rediss://");
      }
      if (this.mode === "cluster" && parsed.pathname.replace(/^\/+/, "") !== "") {
        const db = Number(parsed.pathname.replace(/^\/+/, ""));
        if (!Number.isInteger(db) || db !== 0) {
          throw new ConfigurationError("cluster mode only has database 0");
        }
      }
    }
  }

  static fromEnv(options: FromEnvOptions = {}): Settings {
    const path = configPath(options.config);
    const loaded = path === null ? {} : loadConfig(path);
    const file = { ...(loaded.connection ?? {}), ...(loaded.keys ?? {}) };
    const prefix = options.prefix ?? "REDIS_";
    const value = (name: string): string | undefined => envValue(prefix, name);
    const clusterNodesText = value("CLUSTER_NODES");
    const values: SettingsOptions = {
      url: value("URL") ?? fileString(file.url) ?? null,
      host: value("HOST") ?? fileString(file.host) ?? "localhost",
      port:
        value("PORT") === undefined
          ? fileNumber(file.port, "port", 6379)
          : envInt(value("PORT"), "port", 6379),
      db: value("DB") === undefined ? fileNumber(file.db, "db", 0) : envInt(value("DB"), "db", 0),
      username: value("USERNAME") ?? fileString(file.username) ?? null,
      password: value("PASSWORD") ?? fileString(file.password) ?? null,
      ssl: value("SSL") === undefined ? fileBool(file.ssl) : envBool(value("SSL")),
      backend: value("BACKEND") ?? fileString(file.backend) ?? "redis",
      mode: value("MODE") ?? fileString(file.mode) ?? "standalone",
      clusterNodes:
        clusterNodesText === undefined
          ? fileNodes(file.clusterNodes)
          : clusterNodesText
              .split(",")
              .map((node) => node.trim())
              .filter(Boolean),
      keyLayout: value("KEY_LAYOUT") ?? fileString(file.keyLayout) ?? null,
      keyPrefix: value("KEY_PREFIX") ?? fileString(file.keyPrefix) ?? null,
      tenant: value("TENANT") ?? fileString(file.tenant) ?? null,
    };
    return new Settings({ ...values, ...options.overrides });
  }

  get hasKeySettings(): boolean {
    return this.keyLayout !== null || this.tenant !== null || this.keyPrefix !== null;
  }

  keyBuilder(): KeyBuilder {
    if (this.tenant !== null || this.keyPrefix !== null) {
      return new HashTagKeys({ prefix: this.keyPrefix ?? "rk", tenant: this.tenant });
    }
    if (this.keyLayout !== null) {
      return makeKeyBuilder(this.keyLayout);
    }
    return this.mode === "cluster" ? new HashTagKeys() : new PlainKeys();
  }

  client(): RedisLike {
    return createClient(this);
  }

  toJSON(): Record<string, unknown> {
    return {
      url: this.url === null ? null : redactUrl(this.url),
      host: this.host,
      port: this.port,
      db: this.db,
      password: this.password === null ? null : "***",
      ssl: this.ssl,
      backend: this.backend,
      mode: this.mode,
      username: this.username,
      clusterNodes: this.clusterNodes.map(([host, port]) => `${host}:${port}`),
      keyLayout: this.keyLayout,
      tenant: this.tenant,
      keyPrefix: this.keyPrefix,
    };
  }

  toString(): string {
    return `Settings(${JSON.stringify(this.toJSON())})`;
  }

  [inspect.custom](): string {
    return this.toString();
  }
}
