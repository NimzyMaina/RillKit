import { describe, expect, it } from "vitest";

import { DirectiveError, planDirective } from "../../src/index.js";
import { caseId, cases, keyBuilderFromSpec, object, string } from "../helpers/spec.js";

describe("spec/conformance/directives.json", () => {
  for (const [index, testCase] of cases("directives.json").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      const keys = keyBuilderFromSpec(testCase.builder);
      const expectValue = object(testCase.expect, "expect");
      if (expectValue.status === "REJECTED") {
        expect(() => planDirective(keys, testCase.directive)).toThrow(DirectiveError);
        return;
      }

      const plan = planDirective(keys, testCase.directive);
      const got: Record<string, unknown> = { status: "ACCEPTED", cmd: plan.cmd };
      if ("key" in plan) {
        got.key = plan.key;
        got.channel = plan.channel;
        got.fields = plan.fields;
      } else {
        got.stream = plan.stream;
        got.group = plan.group;
        got.action = plan.action;
      }
      expect(got).toEqual(expectValue);
      expect(string(expectValue.cmd, "expect.cmd")).toBe(plan.cmd);
    });
  }
});
