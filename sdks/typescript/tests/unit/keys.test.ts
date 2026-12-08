import { describe, expect, it } from "vitest";

import {
  ConfigurationError,
  HashTagKeys,
  keyBuilder,
  keySlot,
  PlainKeys,
  Stream,
} from "../../src/index.js";
import { crc16 } from "../../src/keys.js";

describe("key builders", () => {
  it("keeps the plain data keys unchanged", () => {
    const keys = new PlainKeys();
    const stream = new Stream("orders", { dlq: "dead" });
    expect(keys.stream(stream)).toBe("orders");
    expect(keys.dlq(stream)).toBe("dead");
    expect(keys.heartbeat(stream, "billing", "worker-7")).toBe(
      "rillkit:workers:orders:billing:worker-7",
    );
    expect(keys.idempotency(stream, "abc")).toBe("rillkit:done:orders:abc");
    expect(keys.consumers(stream, "billing")).toBe("rillkit:consumers:orders:billing");
  });

  it("escapes colons in a plain consumer registry key", () => {
    expect(new PlainKeys().consumers(new Stream("orders:eu"), "billing")).toBe(
      "rillkit:consumers:orders%3Aeu:billing",
    );
  });

  it("builds hash-tagged keys with the stream in one slot", () => {
    const keys = new HashTagKeys({ prefix: "shop", tenant: "t-42" });
    const stream = new Stream("orders");
    expect(keys.stream(stream)).toBe("shop:{t-42:orders}:stream");
    expect(keys.dlq(stream)).toBe("shop:{t-42:orders}:dlq");
    expect(keys.heartbeat(stream, "billing", "worker-7")).toBe(
      "shop:{t-42:orders}:workers:billing:worker-7",
    );
    expect(keys.stateGlobal()).toBe("shop:{t-42:}:state:global");
    expect(keys.trace("abc")).toBe("shop:{t-42:}:trace:abc");
    expect(keys.logs(stream, "1-0")).toBe("shop:{t-42:orders}:logs:1-0");
    expect(keys.cordonBuffer(stream)).toBe("shop:{t-42:orders}:cordon:buffer");
  });

  it("encodes the characters that would split a hash tag", () => {
    const keys = new HashTagKeys({ prefix: "shop" });
    expect(keys.stream(new Stream("a:b{c}%d"))).toBe("shop:{a%3Ab%7Bc%7D%25d}:stream");
    expect(keys.controlTag()).toBe("{:}");
  });

  it("handles an empty prefix", () => {
    const keys = new HashTagKeys({ prefix: "" });
    expect(keys.stream(new Stream("orders"))).toBe("{orders}:stream");
    expect(keys.stateGlobal()).toBe("{:}:state:global");
  });

  it("rejects an empty hash-tagged stream name, braces in the prefix and an empty tenant", () => {
    expect(() => new HashTagKeys().stream(new Stream(""))).toThrow(ConfigurationError);
    expect(() => new HashTagKeys({ prefix: "a{b" })).toThrow(ConfigurationError);
    expect(() => new HashTagKeys({ tenant: "" })).toThrow(ConfigurationError);
  });

  it("describes each layout", () => {
    expect(new PlainKeys().describe()).toEqual({ layout: "plain", prefix: null, tenant: null });
    expect(new HashTagKeys({ prefix: "rk", tenant: "t-42" }).describe()).toEqual({
      layout: "hashtag",
      prefix: "rk",
      tenant: "t-42",
    });
  });

  it("builds layouts by name and rejects unknown ones", () => {
    expect(keyBuilder("plain")).toBeInstanceOf(PlainKeys);
    expect(keyBuilder("hashtag")).toBeInstanceOf(HashTagKeys);
    expect(() => keyBuilder("custom")).toThrow(ConfigurationError);
  });
});

describe("cluster slots", () => {
  it("computes the CRC16-XMODEM checksum", () => {
    expect(crc16("123456789")).toBe(0x31c3);
  });

  it("matches the key slots in the conformance vectors", () => {
    expect(keySlot("rillkit:state:global")).toBe(3780);
    expect(keySlot("rillkit:nodes")).toBe(4918);
  });

  it("uses only the first non-empty hash tag", () => {
    expect(keySlot("{user1000}.following")).toBe(keySlot("{user1000}.followers"));
    expect(keySlot("foo{}bar")).toBe(crc16("foo{}bar") % 16384);
    expect(keySlot("foo{}{bar}")).toBe(crc16("foo{}{bar}") % 16384);
  });
});
