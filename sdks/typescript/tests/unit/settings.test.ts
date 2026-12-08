import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { afterEach, describe, expect, it, vi } from "vitest";

import { ConfigurationError, Control, HashTagKeys, PlainKeys, Settings } from "../../src/index.js";
import { redactUrl } from "../../src/settings.js";

afterEach(() => {
  vi.unstubAllEnvs();
});

describe("Settings", () => {
  it("reads RILLKIT_* over the legacy REDIS_* names", () => {
    vi.stubEnv("RILLKIT_HOST", "current");
    vi.stubEnv("REDIS_HOST", "legacy");
    expect(Settings.fromEnv().host).toBe("current");
    vi.unstubAllEnvs();
    vi.stubEnv("REDIS_HOST", "legacy");
    expect(Settings.fromEnv().host).toBe("legacy");
  });

  it("parses connection, key and cluster settings", () => {
    vi.stubEnv("RILLKIT_URL", "rediss://cache:6379/0");
    vi.stubEnv("RILLKIT_BACKEND", "valkey");
    vi.stubEnv("RILLKIT_MODE", "cluster");
    vi.stubEnv("RILLKIT_CLUSTER_NODES", "127.0.0.1:7000, 127.0.0.1:7001");
    vi.stubEnv("RILLKIT_KEY_LAYOUT", "hashtag");
    const settings = Settings.fromEnv();
    expect(settings.url).toBe("rediss://cache:6379/0");
    expect(settings.backend).toBe("valkey");
    expect(settings.mode).toBe("cluster");
    expect(settings.clusterNodes).toEqual([
      ["127.0.0.1", 7000],
      ["127.0.0.1", 7001],
    ]);
    expect(settings.keyLayout).toBe("hashtag");
  });

  it("loads a JSON config file and lets environment values win", () => {
    const dir = mkdtempSync(join(tmpdir(), "rillkit-config-"));
    const path = join(dir, "config.json");
    writeFileSync(
      path,
      JSON.stringify({
        connection: { host: "file-host", port: 6380 },
        keys: { tenant: "t-42" },
      }),
    );
    try {
      vi.stubEnv("RILLKIT_HOST", "env-host");
      const settings = Settings.fromEnv({ config: path });
      expect(settings.host).toBe("env-host");
      expect(settings.port).toBe(6380);
      expect(settings.tenant).toBe("t-42");
      expect(settings.keyBuilder()).toBeInstanceOf(HashTagKeys);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("loads TOML, control settings and secret references", () => {
    const dir = mkdtempSync(join(tmpdir(), "rillkit-config-"));
    const path = join(dir, "config.toml");
    writeFileSync(
      path,
      `[connection]
host = "toml-host"
password_env = "TEST_REDIS_PASSWORD"

[keys]
tenant = "t-42"

[control]
mode = "valkey"
node_id = "node-1"
`,
    );
    try {
      vi.stubEnv("TEST_REDIS_PASSWORD", "from-env");
      const settings = Settings.fromEnv({ config: path });
      expect(settings.host).toBe("toml-host");
      expect(settings.password).toBe("from-env");
      const control = Control.fromEnv({ config: path });
      expect(control.mode).toBe("valkey");
      expect(control.nodeId).toBe("node-1");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("rejects literal secrets and unknown config fields", () => {
    const dir = mkdtempSync(join(tmpdir(), "rillkit-config-"));
    try {
      const secret = join(dir, "secret.json");
      writeFileSync(secret, JSON.stringify({ connection: { password: "literal" } }));
      expect(() => Settings.fromEnv({ config: secret })).toThrow(ConfigurationError);

      const unknown = join(dir, "unknown.json");
      writeFileSync(unknown, JSON.stringify({ connection: { nope: true } }));
      expect(() => Settings.fromEnv({ config: unknown })).toThrow(ConfigurationError);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("rejects plain keys combined with a tenant or prefix", () => {
    expect(() => new Settings({ keyLayout: "plain", tenant: "t-42" })).toThrow(ConfigurationError);
    expect(() => new Settings({ keyLayout: "plain", keyPrefix: "shop" })).toThrow(
      ConfigurationError,
    );
  });

  it("rejects a non-zero cluster database and an unknown backend", () => {
    expect(() => new Settings({ mode: "cluster", db: 1 })).toThrow(ConfigurationError);
    expect(() => new Settings({ backend: "redis-py" })).toThrow(ConfigurationError);
    expect(() => new Settings({ mode: "sentinel" })).toThrow(ConfigurationError);
  });

  it("selects the key builder from the settings", () => {
    expect(new Settings().keyBuilder()).toBeInstanceOf(PlainKeys);
    expect(new Settings({ keyLayout: "hashtag" }).keyBuilder()).toBeInstanceOf(HashTagKeys);
    expect(new Settings({ tenant: "t-42" }).keyBuilder()).toBeInstanceOf(HashTagKeys);
    expect(new Settings({ mode: "cluster" }).keyBuilder()).toBeInstanceOf(HashTagKeys);
  });

  it("redacts a url and a password", () => {
    const settings = new Settings({
      url: "redis://user:secret@cache:6379/0?password=also-secret",
      password: "hidden",
    });
    const json = settings.toJSON();
    expect(json.password).toBe("***");
    expect(String(json.url)).not.toContain("secret");
    expect(String(json.url)).toContain("***");
    expect(String(settings)).not.toContain("hidden");
  });

  it("redacts a lone username and secret query parameters", () => {
    expect(redactUrl("redis://user@cache:6379/0?token=abc")).not.toContain("user");
    expect(redactUrl("redis://cache:6379/0?token=abc")).not.toContain("abc");
  });

  it("rejects an invalid url scheme", () => {
    expect(() => new Settings({ url: "http://cache:6379" })).toThrow(ConfigurationError);
  });

  it("validates and redacts control settings", () => {
    expect(() => new Control({ mode: "relay" })).toThrow(ConfigurationError);
    const control = new Control({
      mode: "relay",
      url: "wss://cloud.example.test",
      apiKey: "super-secret",
    });
    expect(control.enabled).toBe(true);
    expect(String(control)).not.toContain("super-secret");
    expect(String(control)).toContain("***");
  });
});
