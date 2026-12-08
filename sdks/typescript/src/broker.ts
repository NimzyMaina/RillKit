import {
  isCluster,
  parseRangeReply,
  parseStringArray,
  type RedisLike,
  replayFromDlq,
  toText,
  trimOptions,
  type XAddOptions,
} from "./clients.js";
import { Control } from "./config.js";
import { type Handler, replayEntry, type SubscribeOptions, Subscriber } from "./consumer.js";
import type { ControlPlane } from "./control/control-plane.js";
import { ConfigurationError, PublishError } from "./exceptions.js";
import { HashTagKeys, type KeyBuilder, PlainKeys } from "./keys.js";
import { createLogger, type Logger } from "./logger.js";
import { LogCapture } from "./logs.js";
import type { Middleware, PublishCommand } from "./middleware.js";
import { type FromEnvOptions, Settings, type SettingsOptions } from "./settings.js";
import { asStream, Stream, type StreamLike } from "./stream.js";
import { TraceContext } from "./tracing.js";

type Hook = () => void | Promise<void>;

export interface BrokerOptions {
  url?: string;
  client?: RedisLike;
  settings?: Settings;
  middlewares?: Middleware[];
  keys?: KeyBuilder;
  logger?: Logger;
  control?: Control;
}

export interface PublishOptions {
  maxlen?: number;
  approximate?: boolean;
}

export interface StopOptions {
  timeoutMs?: number;
  force?: boolean;
}

export interface RunOptions {
  signal?: AbortSignal;
  handleSignals?: boolean;
  shutdownTimeoutMs?: number;
}

interface Hooks {
  onStartup: Hook[];
  afterStartup: Hook[];
  onShutdown: Hook[];
  afterShutdown: Hook[];
}

interface EncodedEntry {
  key: string;
  fields: Record<string, string>;
  options: XAddOptions | undefined;
}

/** Owns the client, the subscribers and the lifecycle hooks. */
export class Broker {
  readonly settings: Settings | null;
  readonly client: RedisLike;
  readonly keys: KeyBuilder;
  readonly logger: Logger;
  readonly controlSettings: Control;
  control: ControlPlane | undefined;
  readonly middleware: Middleware[] = [];
  readonly subscribers: Array<Subscriber<unknown>> = [];

  private readonly stopController = new AbortController();
  private readonly hooks: Hooks = {
    onStartup: [],
    afterStartup: [],
    onShutdown: [],
    afterShutdown: [],
  };
  private started = false;
  private stopped = false;

  constructor(options: BrokerOptions = {}) {
    const settings =
      options.settings ??
      (options.client === undefined
        ? options.url === undefined
          ? new Settings()
          : new Settings({ url: options.url })
        : null);
    this.settings = settings;
    this.client = options.client ?? (settings as Settings).client();
    this.keys =
      options.keys ??
      (this.settings?.hasKeySettings
        ? this.settings.keyBuilder()
        : isCluster(this.client)
          ? new HashTagKeys()
          : new PlainKeys());
    this.logger = options.logger ?? createLogger();
    this.client.on?.("error", (error) => {
      this.logger.error(
        `redis client error: ${error instanceof Error ? error.message : String(error)}`,
      );
    });
    this.controlSettings = options.control ?? Control.fromEnv();
    const provided = options.middlewares ?? [];
    if (this.controlSettings.enabled) {
      if (!provided.some((middleware) => middleware instanceof TraceContext)) {
        this.use(new TraceContext());
      }
      if (
        this.controlSettings.captureLogs &&
        !provided.some((middleware) => middleware instanceof LogCapture)
      ) {
        this.use(new LogCapture());
      }
    }
    for (const middleware of provided) {
      this.use(middleware);
    }
  }

  static fromEnv(options: FromEnvOptions & BrokerOptions = {}): Broker {
    const {
      prefix,
      config,
      settings: explicitSettings,
      control: explicitControl,
      ...rest
    } = options;
    const overrides: SettingsOptions = {};
    if (rest.url !== undefined) {
      overrides.url = rest.url;
    }
    const settings =
      explicitSettings ??
      Settings.fromEnv({
        ...(prefix !== undefined ? { prefix } : {}),
        ...(config !== undefined ? { config } : {}),
        ...(Object.keys(overrides).length > 0 ? { overrides } : {}),
      });
    const control = explicitControl ?? Control.fromEnv(config === undefined ? {} : { config });
    return new Broker({ ...rest, settings, control });
  }

  get signal(): AbortSignal {
    return this.stopController.signal;
  }

  use(middleware: Middleware): Middleware {
    middleware.broker = this;
    this.middleware.push(middleware);
    return middleware;
  }

  subscribe<T>(
    stream: StreamLike<T>,
    handler: Handler<T>,
    options: SubscribeOptions = {},
  ): Subscriber<T> {
    const resolved = asStream(stream);
    const target = options.group
      ? new Stream<T>(resolved.name, {
          group: options.group,
          ...(resolved.dlq !== undefined ? { dlq: resolved.dlq } : {}),
          ...(resolved.maxlen !== undefined ? { maxlen: resolved.maxlen } : {}),
          codec: resolved.codec,
          ...(resolved.schema !== undefined ? { schema: resolved.schema } : {}),
        })
      : resolved;
    for (const middleware of options.middlewares ?? []) {
      middleware.broker = this;
    }
    const subscriber = new Subscriber<T>(this, target, handler, options);
    this.subscribers.push(subscriber as unknown as Subscriber<unknown>);
    return subscriber;
  }

  async publish<T>(stream: StreamLike<T>, body: T, options: PublishOptions = {}): Promise<string> {
    const resolved = asStream(stream);
    const command: PublishCommand<T> = {
      stream: resolved,
      body,
      maxlen: options.maxlen ?? resolved.maxlen,
      approximate: options.approximate ?? true,
      headers: {},
    };
    let call = async (cmd: PublishCommand<T>): Promise<string> => this.xadd(cmd);
    for (const middleware of [...this.middleware].reverse()) {
      const next = call;
      call = async (cmd) => {
        if (!middleware.publishScope) {
          return next(cmd);
        }
        return await middleware.publishScope(next, cmd);
      };
    }
    return call(command);
  }

  async publishMany<T>(
    stream: StreamLike<T>,
    bodies: Iterable<T>,
    options: PublishOptions = {},
  ): Promise<string[]> {
    const resolved = asStream(stream);
    const entries: EncodedEntry[] = [];
    const collect = async (command: PublishCommand<T>): Promise<string> => {
      entries.push(this.encode(command));
      return "";
    };
    let call: (cmd: PublishCommand<T>) => Promise<string> = collect;
    for (const middleware of [...this.middleware].reverse()) {
      const next = call;
      call = async (cmd) => {
        if (!middleware.publishScope) {
          return next(cmd);
        }
        return await middleware.publishScope(next, cmd);
      };
    }
    for (const body of bodies) {
      await call({
        stream: resolved,
        body,
        maxlen: options.maxlen ?? resolved.maxlen,
        approximate: options.approximate ?? true,
        headers: {},
      });
    }
    if (entries.length === 0) {
      return [];
    }
    try {
      const ids = await Promise.all(
        entries.map((entry) => this.client.xAdd(entry.key, "*", entry.fields, entry.options)),
      );
      return ids.map(toText);
    } catch (error) {
      throw new PublishError(
        `could not publish to ${resolved.name}: ${error instanceof Error ? error.message : String(error)}`,
        { cause: error },
      );
    }
  }

  private encode<T>(command: PublishCommand<T>): EncodedEntry {
    try {
      const payload = command.stream.codec.encode(command.body);
      return {
        key: this.keys.stream(command.stream),
        fields: { data: payload, ...command.headers },
        options: trimOptions(command.maxlen, command.approximate),
      };
    } catch (error) {
      if (error instanceof PublishError) {
        throw error;
      }
      throw new PublishError(
        `could not publish to ${command.stream.name}: ${error instanceof Error ? error.message : String(error)}`,
        { cause: error },
      );
    }
  }

  private async xadd<T>(command: PublishCommand<T>): Promise<string> {
    const encoded = this.encode(command);
    try {
      return toText(await this.client.xAdd(encoded.key, "*", encoded.fields, encoded.options));
    } catch (error) {
      if (error instanceof PublishError) {
        throw error;
      }
      throw new PublishError(
        `could not publish to ${command.stream.name}: ${error instanceof Error ? error.message : String(error)}`,
        { cause: error },
      );
    }
  }

  onStartup(func: Hook): Hook {
    this.hooks.onStartup.push(func);
    return func;
  }

  afterStartup(func: Hook): Hook {
    this.hooks.afterStartup.push(func);
    return func;
  }

  onShutdown(func: Hook): Hook {
    this.hooks.onShutdown.push(func);
    return func;
  }

  afterShutdown(func: Hook): Hook {
    this.hooks.afterShutdown.push(func);
    return func;
  }

  private async runHooks(name: keyof Hooks): Promise<void> {
    for (const hook of this.hooks[name]) {
      await hook();
    }
  }

  async start(): Promise<void> {
    if (this.started) {
      return;
    }
    if (this.stopped) {
      throw new ConfigurationError("a stopped broker cannot be started again");
    }
    this.started = true;
    await this.runHooks("onStartup");
    if (this.client.isOpen !== true) {
      await this.client.connect();
    }
    await this.client.ping();
    for (const subscriber of this.subscribers) {
      await subscriber.setup();
    }
    if (this.controlSettings.enabled) {
      const { ControlPlane } = await import("./control/control-plane.js");
      this.control = new ControlPlane(this, this.controlSettings);
      await this.control.hydrate();
    }
    for (const subscriber of this.subscribers) {
      await subscriber.start();
    }
    if (this.control) {
      await this.control.start();
    }
    await this.runHooks("afterStartup");
  }

  async stop(options: StopOptions = {}): Promise<void> {
    if (this.stopped) {
      return;
    }
    this.stopped = true;
    this.stopController.abort();
    for (const subscriber of this.subscribers) {
      subscriber.stop();
    }
    if (options.force) {
      for (const subscriber of this.subscribers) {
        subscriber.forceClose();
      }
    }
    await Promise.all(this.subscribers.map((subscriber) => subscriber.join(options.timeoutMs)));
    try {
      // The control listener owns a duplicate connection and its own intervals. Stop it while
      // the main client is still open, so it can remove the node heartbeat, and before `quit()`
      // so it cannot start reconnecting against a closed client.
      await this.control?.stop(options.timeoutMs);
    } finally {
      try {
        await this.runHooks("onShutdown");
      } finally {
        try {
          if (this.client.isOpen !== false) {
            await this.client.quit();
          }
        } finally {
          await this.runHooks("afterShutdown");
        }
      }
    }
  }

  async run(options: RunOptions = {}): Promise<void> {
    const handleSignals = options.handleSignals ?? true;
    const controller = new AbortController();
    const signal = options.signal ?? controller.signal;
    const stopOptions: StopOptions =
      options.shutdownTimeoutMs === undefined ? {} : { timeoutMs: options.shutdownTimeoutMs };
    const onAbort = (): void => {
      void this.stop(stopOptions);
    };
    signal.addEventListener("abort", onAbort, { once: true });

    const handlers = new Map<NodeJS.Signals, () => void>();
    if (handleSignals) {
      for (const name of ["SIGINT", "SIGTERM"] as const) {
        const handler = (): void => {
          if (this.stopController.signal.aborted) {
            void this.stop({ force: true, timeoutMs: 1000 });
          } else {
            controller.abort();
          }
        };
        process.on(name, handler);
        handlers.set(name, handler);
      }
    }

    try {
      await this.start();
      if (this.subscribers.length === 0) {
        await this.stop(stopOptions);
        return;
      }
      await new Promise<void>((resolve) => {
        let timer: NodeJS.Timeout | undefined;
        const finish = (): void => {
          if (timer !== undefined) {
            clearTimeout(timer);
          }
          signal.removeEventListener("abort", check);
          resolve();
        };
        const check = (): void => {
          if (signal.aborted || this.subscribers.every((subscriber) => !subscriber.isAlive())) {
            finish();
            return;
          }
          timer = setTimeout(check, 100);
        };
        signal.addEventListener("abort", check, { once: true });
        check();
      });
      await this.stop(stopOptions);
    } finally {
      for (const [name, handler] of handlers) {
        process.off(name, handler);
      }
      signal.removeEventListener("abort", onAbort);
    }
  }

  async activeWorkers(stream: StreamLike, group?: string): Promise<string[]> {
    const resolved = asStream(stream);
    const groupName = group ?? resolved.group;
    if (!groupName) {
      throw new Error(`stream ${JSON.stringify(resolved.name)} needs a group`);
    }
    const reply = await this.client.zRangeByScore(
      this.keys.consumers(resolved, groupName),
      Date.now(),
      "+inf",
    );
    return parseStringArray(reply).sort();
  }

  async replayDlq(stream: StreamLike, count = 100): Promise<number> {
    const resolved = asStream(stream);
    const streamKey = this.keys.stream(resolved);
    const dlqKey = this.keys.dlq(resolved);
    const entries = parseRangeReply(await this.client.xRange(dlqKey, "-", "+"));
    let moved = 0;
    for (const entry of entries.slice(0, Math.max(0, count))) {
      await replayFromDlq(this.client, streamKey, dlqKey, entry.id, replayEntry(entry.fields));
      moved += 1;
    }
    return moved;
  }

  async replayDlqEntries(
    stream: StreamLike,
    ids: string[],
    data: Record<string, string> = {},
  ): Promise<[number, string[]]> {
    const resolved = asStream(stream);
    const streamKey = this.keys.stream(resolved);
    const dlqKey = this.keys.dlq(resolved);
    let moved = 0;
    const missing: string[] = [];
    for (const id of ids) {
      const rows = parseRangeReply(await this.client.xRange(dlqKey, id, id));
      const row = rows[0];
      if (row === undefined) {
        missing.push(id);
        continue;
      }
      const fields = replayEntry(row.fields);
      const replacement = data[id];
      if (replacement !== undefined) {
        fields.data = replacement;
      }
      await replayFromDlq(this.client, streamKey, dlqKey, id, fields);
      moved += 1;
    }
    return [moved, missing];
  }

  async deleteDlqEntries(stream: StreamLike, ids: string[]): Promise<number> {
    return Number(await this.client.xDel(this.keys.dlq(asStream(stream)), ids));
  }

  async purgeDlq(stream: StreamLike): Promise<number> {
    const key = this.keys.dlq(asStream(stream));
    const count = Number(await this.client.xLen(key));
    await this.client.del(key);
    return count;
  }

  async createGroup(stream: StreamLike, group: string, start = "$"): Promise<boolean> {
    try {
      await this.client.xGroupCreate(this.keys.stream(asStream(stream)), group, start, {
        MKSTREAM: true,
      });
      return true;
    } catch (error) {
      if (String(error).includes("BUSYGROUP")) {
        return false;
      }
      throw error;
    }
  }
}
