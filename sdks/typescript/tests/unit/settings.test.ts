import { afterEach, describe, expect, it, vi } from "vitest";

import { ConfigurationError, HashTagKeys, PlainKeys, Settings } from "../../src/index.js";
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

  it("rejects a config file until 0.2.0", () => {
    vi.stubEnv("RILLKIT_CONFIG", "/tmp/rillkit.toml");
    expect(() => Settings.fromEnv()).toThrow(ConfigurationError);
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
});
