import { describe, expect, it } from "vitest";

import { ConfigurationError, type KeyBuilder, keySlot } from "../../src/index.js";
import { Stream } from "../../src/stream.js";
import {
  array,
  caseId,
  cases,
  keyBuilderFromSpec,
  number,
  object,
  string,
} from "../helpers/spec.js";

const STREAM_KINDS = new Set([
  "stream",
  "dlq",
  "heartbeat",
  "consumers",
  "idempotency",
  "logs",
  "cordon",
  "cordon_buffer",
  "state_stream",
]);

const METHOD_NAMES: Readonly<Record<string, string>> = {
  broadcast_channel: "broadcastChannel",
  cordon_buffer: "cordonBuffer",
  node_channel: "nodeChannel",
  state_global: "stateGlobal",
  state_node: "stateNode",
  state_stream: "stateStream",
};

function invoke(keys: KeyBuilder, kind: string, args: unknown[]): string {
  const methodName = METHOD_NAMES[kind] ?? kind;
  const method = (
    keys as unknown as Record<string, ((...params: unknown[]) => string) | undefined>
  )[methodName];
  if (typeof method !== "function") {
    throw new Error(`unknown key kind ${kind}`);
  }
  return method.apply(keys, args);
}

function buildKey(keys: KeyBuilder, kind: string, args: ReturnType<typeof object>): string {
  if (STREAM_KINDS.has(kind)) {
    const streamSpec = object(args.stream, "args.stream");
    const options =
      streamSpec.dlq === undefined || streamSpec.dlq === null
        ? {}
        : { dlq: string(streamSpec.dlq, "args.stream.dlq") };
    const stream = new Stream(string(streamSpec.name, "args.stream.name"), options);
    const rest: unknown[] = [];
    for (const name of ["group", "consumer", "key", "msg_id"]) {
      if (args[name] !== undefined) {
        rest.push(args[name]);
      }
    }
    return invoke(keys, kind, [stream, ...rest]);
  }
  const rest: unknown[] = [];
  for (const name of ["node_id", "directive_id", "trace_id"]) {
    if (args[name] !== undefined) {
      rest.push(args[name]);
    }
  }
  return invoke(keys, kind, rest);
}

describe("spec/conformance/keys.json", () => {
  for (const [index, testCase] of cases("keys.json").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      const kind = string(testCase.kind, "kind");
      const args = object(testCase.args, "args");
      if (testCase.expect_error !== undefined) {
        expect(() => buildKey(keyBuilderFromSpec(testCase.builder), kind, args)).toThrow(
          ConfigurationError,
        );
        return;
      }
      const keys = keyBuilderFromSpec(testCase.builder);
      const key = buildKey(keys, kind, args);
      expect(key).toBe(string(testCase.expect, "expect"));
      expect(keySlot(key)).toBe(number(testCase.slot, "slot"));
    });
  }
});

describe("keys.json runner guard", () => {
  it("loads every case", () => {
    expect(array(cases("keys.json"), "keys cases").length).toBeGreaterThan(0);
  });
});
