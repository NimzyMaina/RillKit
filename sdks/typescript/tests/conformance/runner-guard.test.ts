import { describe, expect, it } from "vitest";

import { vectorFiles } from "../helpers/spec.js";

const RUNNERS = [
  "data_plane.json",
  "desired_state.json",
  "directives.json",
  "keys.json",
  "traceparent.json",
];

describe("spec/conformance runner coverage", () => {
  it("has a runner for every vector file", () => {
    expect(vectorFiles()).toEqual(RUNNERS);
  });
});
