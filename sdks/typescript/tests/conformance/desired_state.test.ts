import { describe, expect, it } from "vitest";
import { resolveDesired } from "../../src/index.js";
import { caseId, cases, object, optionalStringRecord, string } from "../helpers/spec.js";

function subscription(value: unknown): [string, string] | null {
  if (value === null || value === undefined) {
    return null;
  }
  const spec = object(value, "subscription");
  return [string(spec.stream, "subscription.stream"), string(spec.group, "subscription.group")];
}

describe("spec/conformance/desired_state.json", () => {
  for (const [index, testCase] of cases("desired_state.json").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      const got = resolveDesired(
        optionalStringRecord(testCase.global, "global"),
        optionalStringRecord(testCase.stream, "stream"),
        optionalStringRecord(testCase.node, "node"),
        subscription(testCase.subscription),
      );
      expect({
        state: got.state,
        concurrency: got.concurrency,
        block_ms: got.blockMs,
        batch_size: got.batchSize,
      }).toEqual(object(testCase.expect, "expect"));
    });
  }
});
