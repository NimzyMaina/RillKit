import { readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { describe, expect, it } from "vitest";

import { version } from "../../src/index.js";

const here = dirname(fileURLToPath(import.meta.url));

describe("package metadata", () => {
  it("keeps the exported version in step with package.json", () => {
    const pkg = JSON.parse(readFileSync(resolve(here, "../../package.json"), "utf8")) as {
      name: string;
      version: string;
    };
    expect(pkg.name).toBe("rillkit");
    expect(pkg.version).toBe(version);
  });
});
