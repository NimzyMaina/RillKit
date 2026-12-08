import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";

import { Ajv2020 } from "ajv/dist/2020.js";
import { describe, expect, it } from "vitest";

import { PROTOCOL_DIR } from "../helpers/spec.js";

const schemas = readdirSync(PROTOCOL_DIR)
  .filter((name) => name.endsWith(".json"))
  .map((name) => ({
    name,
    value: JSON.parse(readFileSync(join(PROTOCOL_DIR, name), "utf8")) as Record<string, unknown>,
  }));

const ajv = new Ajv2020({ allErrors: true, strict: false });
for (const schema of schemas) {
  ajv.addSchema(schema.value);
}

describe("spec/protocol/v1", () => {
  for (const example of readdirSync(join(PROTOCOL_DIR, "examples")).filter((name) =>
    name.endsWith(".json"),
  )) {
    it(`validates examples/${example}`, () => {
      const schema = schemas.find((candidate) => candidate.name === example)?.value;
      expect(schema).toBeDefined();
      const id = schema?.$id;
      expect(typeof id).toBe("string");
      const document = JSON.parse(
        readFileSync(join(PROTOCOL_DIR, "examples", example), "utf8"),
      ) as unknown;
      const valid = ajv.validate(id as string, document);
      expect(ajv.errors ?? []).toEqual([]);
      expect(valid).toBe(true);
    });
  }
});
