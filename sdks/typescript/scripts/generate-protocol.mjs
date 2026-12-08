/**
 * Generate TypeScript types from the shared control-plane JSON Schemas.
 * Run with: npm run generate:protocol
 */
import { mkdirSync, readdirSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import { compileFromFile } from "json-schema-to-typescript";

const here = dirname(fileURLToPath(import.meta.url));
const root = resolve(here, "..");
const schemaDir = resolve(root, "../../spec/protocol/v1");
const outDir = resolve(root, "src/protocol/v1");

mkdirSync(outDir, { recursive: true });

const schemas = readdirSync(schemaDir)
  .filter((name) => name.endsWith(".json"))
  .sort();

for (const schema of schemas) {
  const output = await compileFromFile(join(schemaDir, schema), {
    additionalProperties: false,
    bannerComment: `/* Generated from spec/protocol/v1/${schema}. Do not edit by hand; run npm run generate:protocol. */`,
    enableConstEnums: false,
    style: {
      printWidth: 100,
      semi: true,
      singleQuote: false,
    },
  });
  const target = join(outDir, schema.replace(/\.json$/, ".ts"));
  writeFileSync(target, output);
  console.log(`${schema} -> ${target.slice(root.length + 1)}`);
}
