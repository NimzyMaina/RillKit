import { describe, expect, it } from "vitest";

import { parseTraceparent } from "../../src/index.js";
import { cases, object } from "../helpers/spec.js";

describe("spec/conformance/traceparent.json", () => {
  for (const [index, testCase] of cases("traceparent.json").entries()) {
    it(`${index}: ${String(testCase.traceparent)}`, () => {
      const span = parseTraceparent(
        typeof testCase.traceparent === "string" ? testCase.traceparent : null,
      );
      const got =
        span === null ? null : { trace_id: span.traceId, span_id: span.spanId, flags: span.flags };
      expect(got).toEqual(testCase.expect === null ? null : object(testCase.expect, "expect"));
    });
  }
});
