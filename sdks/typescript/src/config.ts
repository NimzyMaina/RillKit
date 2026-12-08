/** The optional JSON/TOML config file and the control-plane switch. */
import { readFileSync } from "node:fs";
import { hostname } from "node:os";
import { extname } from "node:path";

import { parse as parseToml } from "smol-toml";

import { ConfigurationError } from "./exceptions.js";

export const CONTROL_MODES = ["off", "valkey", "relay"] as const;
export type ControlMode = (typeof CONTROL_MODES)[number];

const FIELDS = {
  connection: {
    url: "url",
    host: "host",
    port: "port",
    db: "db",
    username: "username",
    password: "password",
    ssl: "ssl",
    backend: "backend",
    mode: "mode",
    cluster_nodes: "clusterNodes",
  },
  keys: { layout: "keyLayout", prefix: "keyPrefix", tenant: "tenant" },
  control: {
    mode: "mode",
    url: "url",
    api_key: "apiKey",
    node_id: "nodeId",
    heartbeat_interval: "heartbeatInterval",
    refresh_interval: "refreshInterval",
    capture_logs: "captureLogs",
    insecure: "insecure",
    inspect_messages: "inspectMessages",
    trace_records: "traceRecords",
  },
} as const;

type Section = keyof typeof FIELDS;
type ConfigBody = Record<string, unknown>;
export type LoadedConfig = Partial<Record<Section, ConfigBody>>;

const SECTIONS = Object.keys(FIELDS) as Section[];
const SECRETS = new Set(["password", "api_key"]);
const REFERENCE_ONLY_OK = new Set(["url"]);

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseFile(path: string): unknown {
  let raw: string;
  try {
    raw = readFileSync(path, "utf8");
  } catch (error) {
    throw new ConfigurationError(
      `cannot read config file ${path}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  const extension = extname(path).toLowerCase();
  try {
    if (extension === ".json") {
      return JSON.parse(raw) as unknown;
    }
    if (extension === ".toml") {
      return parseToml(raw);
    }
  } catch (error) {
    throw new ConfigurationError(
      `config file ${path} is not valid: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
  if (extension === ".yaml" || extension === ".yml") {
    throw new ConfigurationError("YAML config files are not supported yet; use TOML or JSON");
  }
  throw new ConfigurationError(
    `config file ${path}: unknown extension ${JSON.stringify(extension)}, expected .toml or .json`,
  );
}

function reference(section: string, name: string, how: "env" | "file", value: unknown): string {
  if (typeof value !== "string" || value.length === 0) {
    throw new ConfigurationError(`[${section}] ${name}_${how} must be a non-empty string`);
  }
  if (how === "env") {
    const resolved = process.env[value];
    if (!resolved) {
      throw new ConfigurationError(`[${section}] ${name}_env: variable ${value} is not set`);
    }
    return resolved;
  }
  try {
    return readFileSync(value, "utf8").trim();
  } catch (error) {
    throw new ConfigurationError(
      `[${section}] ${name}_file: cannot read ${value}: ${error instanceof Error ? error.message : String(error)}`,
    );
  }
}

function looksSecret(value: string): boolean {
  try {
    return new URL(value).password !== "";
  } catch {
    return false;
  }
}

/**
 * Read a config file. Secrets must be references (`*_env` or `*_file`), never literals; a URL
 * that carries a password must use `url_env` or `url_file`. Unknown sections and fields fail.
 */
export function loadConfig(path: string): LoadedConfig {
  const data = parseFile(path);
  if (!isRecord(data)) {
    throw new ConfigurationError(`config file ${path} must hold a table of sections`);
  }
  const result: LoadedConfig = {};
  for (const [section, body] of Object.entries(data)) {
    if (!(SECTIONS as string[]).includes(section)) {
      throw new ConfigurationError(
        `config file ${path}: unknown section [${section}], expected one of ${SECTIONS.join(", ")}`,
      );
    }
    if (!isRecord(body)) {
      throw new ConfigurationError(`config file ${path}: [${section}] must be a table`);
    }
    const fields = FIELDS[section as Section] as Record<string, string>;
    const values: ConfigBody = {};
    for (const [key, rawValue] of Object.entries(body)) {
      let name = key;
      let how: "env" | "file" | undefined;
      for (const suffix of ["_env", "_file"] as const) {
        if (key.endsWith(suffix)) {
          const base = key.slice(0, -suffix.length);
          if (Object.hasOwn(fields, base)) {
            name = base;
            how = suffix.slice(1) as "env" | "file";
          }
        }
      }
      if (!Object.hasOwn(fields, name)) {
        throw new ConfigurationError(
          `config file ${path}: unknown field ${JSON.stringify(key)} in [${section}]`,
        );
      }
      let value = rawValue;
      if (how !== undefined) {
        if (!SECRETS.has(name) && !REFERENCE_ONLY_OK.has(name)) {
          throw new ConfigurationError(
            `config file ${path}: [${section}] ${name} cannot be given by reference`,
          );
        }
        value = reference(section, name, how, rawValue);
      } else if (SECRETS.has(name)) {
        throw new ConfigurationError(
          `config file ${path}: [${section}] ${name} must not be stored in the file, use ${name}_env or ${name}_file`,
        );
      } else if (name === "url" && typeof value === "string" && looksSecret(value)) {
        throw new ConfigurationError(
          `config file ${path}: [${section}] url carries a password, use url_env or url_file`,
        );
      }
      const target = fields[name] as string;
      if (Object.hasOwn(values, target)) {
        throw new ConfigurationError(`config file ${path}: [${section}] ${name} is set twice`);
      }
      values[target] = value;
    }
    result[section as Section] = values;
  }
  return result;
}

export function configPath(config?: string): string | null {
  const value = config ?? process.env.RILLKIT_CONFIG;
  return value ? value : null;
}

export function defaultNodeId(): string {
  return `${hostname()}-${process.pid}`;
}

export interface ControlOptions {
  mode?: string | undefined;
  url?: string | null | undefined;
  apiKey?: string | null | undefined;
  nodeId?: string | null | undefined;
  heartbeatInterval?: number | undefined;
  refreshInterval?: number | undefined;
  captureLogs?: boolean | undefined;
  insecure?: boolean | undefined;
  inspectMessages?: boolean | undefined;
  traceRecords?: boolean | undefined;
}

function controlBool(value: unknown): boolean {
  if (typeof value === "boolean") {
    return value;
  }
  if (typeof value === "string") {
    return ["1", "true", "yes", "on"].includes(value.toLowerCase());
  }
  return false;
}

function controlNumber(value: unknown, name: string, fallback: number): number {
  if (value === undefined || value === null || value === "") {
    return fallback;
  }
  const number = Number(value);
  if (!Number.isFinite(number) || number <= 0) {
    throw new ConfigurationError(`${name} must be a positive number`);
  }
  return number;
}

/** Whether and how this worker is managed by the RillKit control plane. */
export class Control {
  readonly mode: ControlMode;
  readonly url: string | null;
  readonly apiKey: string | null;
  readonly nodeId: string | null;
  readonly heartbeatInterval: number;
  readonly refreshInterval: number;
  readonly captureLogs: boolean;
  readonly insecure: boolean;
  readonly inspectMessages: boolean;
  readonly traceRecords: boolean;

  constructor(options: ControlOptions = {}) {
    this.mode = String(options.mode ?? "off")
      .trim()
      .toLowerCase() as ControlMode;
    if (!CONTROL_MODES.includes(this.mode)) {
      throw new ConfigurationError(
        `unknown control mode ${JSON.stringify(this.mode)}, expected one of ${CONTROL_MODES.join(", ")}`,
      );
    }
    this.url = options.url ?? null;
    this.apiKey = options.apiKey ?? null;
    this.nodeId = options.nodeId ?? null;
    this.heartbeatInterval = controlNumber(options.heartbeatInterval, "heartbeatInterval", 10);
    this.refreshInterval = controlNumber(options.refreshInterval, "refreshInterval", 30);
    this.captureLogs = controlBool(options.captureLogs);
    this.insecure = controlBool(options.insecure);
    this.inspectMessages = controlBool(options.inspectMessages);
    this.traceRecords = controlBool(options.traceRecords);

    if (this.nodeId !== null && this.nodeId.length === 0) {
      throw new ConfigurationError("nodeId must be a non-empty string or null");
    }
    if (this.mode === "relay") {
      if (!this.url) {
        throw new ConfigurationError("control mode 'relay' needs a url (RILLKIT_CONTROL_URL)");
      }
      if (!this.apiKey) {
        throw new ConfigurationError("control mode 'relay' needs an apiKey (RILLKIT_API_KEY)");
      }
      let parsed: URL;
      try {
        parsed = new URL(this.url);
      } catch (error) {
        throw new ConfigurationError(
          `invalid control url: ${error instanceof Error ? error.message : String(error)}`,
        );
      }
      const scheme = parsed.protocol.replace(/:$/, "");
      if (scheme === "ws" || scheme === "http") {
        const loopback = ["localhost", "127.0.0.1", "::1"].includes(parsed.hostname);
        if (!loopback && !this.insecure) {
          throw new ConfigurationError(
            "the control url must use wss:// or https://; ws:// is only allowed for localhost or with insecure=true",
          );
        }
      } else if (scheme !== "wss" && scheme !== "https") {
        throw new ConfigurationError("the control url must use wss:// or https://");
      }
    }
  }

  get enabled(): boolean {
    return this.mode !== "off";
  }

  static fromEnv(options: { config?: string } = {}): Control {
    const path = configPath(options.config);
    const file = path === null ? {} : (loadConfig(path).control ?? {});
    const value = (name: string, key: string): unknown => {
      const env = process.env[`RILLKIT_${name}`];
      if (env !== undefined && env !== "") {
        return env;
      }
      return file[key];
    };
    return new Control({
      mode: value("CONTROL", "mode") as string | undefined,
      url: value("CONTROL_URL", "url") as string | undefined,
      apiKey: value("API_KEY", "apiKey") as string | undefined,
      nodeId: value("NODE_ID", "nodeId") as string | undefined,
      heartbeatInterval: value("HEARTBEAT_INTERVAL", "heartbeatInterval") as number | undefined,
      refreshInterval: value("REFRESH_INTERVAL", "refreshInterval") as number | undefined,
      captureLogs: value("CAPTURE_LOGS", "captureLogs") as boolean | undefined,
      insecure: value("CONTROL_INSECURE", "insecure") as boolean | undefined,
      inspectMessages: value("INSPECT_MESSAGES", "inspectMessages") as boolean | undefined,
      traceRecords: value("TRACE_RECORDS", "traceRecords") as boolean | undefined,
    });
  }

  toJSON(): Record<string, unknown> {
    return {
      mode: this.mode,
      url: this.url,
      apiKey: this.apiKey === null ? null : "***",
      nodeId: this.nodeId,
      heartbeatInterval: this.heartbeatInterval,
      refreshInterval: this.refreshInterval,
      captureLogs: this.captureLogs,
      insecure: this.insecure,
      inspectMessages: this.inspectMessages,
      traceRecords: this.traceRecords,
    };
  }

  toString(): string {
    return `Control(${JSON.stringify(this.toJSON())})`;
  }
}
