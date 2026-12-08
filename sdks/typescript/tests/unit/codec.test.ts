import { describe, expect, it } from "vitest";

import { DecodeError, JsonCodec, PublishError, Stream } from "../../src/index.js";

describe("JsonCodec", () => {
  it("round-trips JSON values", () => {
    const codec = new JsonCodec<{ id: number }>();
    expect(codec.encode({ id: 1 })).toBe('{"id":1}');
    expect(codec.decode('{"id":1}')).toEqual({ id: 1 });
  });

  it("rejects invalid JSON with a DecodeError", () => {
    expect(() => new JsonCodec().decode("{")).toThrow(DecodeError);
  });

  it("rejects values that JSON cannot encode with a PublishError", () => {
    expect(() => new JsonCodec<bigint>().encode(1n)).toThrow(PublishError);
    expect(() => new JsonCodec<undefined>().encode(undefined)).toThrow(PublishError);
  });
});

describe("Stream", () => {
  it("names the default DLQ", () => {
    expect(new Stream("orders").dlqName).toBe("orders-dlq");
    expect(new Stream("orders", { dlq: "failed" }).dlqName).toBe("failed");
  });
});
