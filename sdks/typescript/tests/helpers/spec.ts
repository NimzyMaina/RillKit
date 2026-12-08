import { readdirSync, readFileSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

import {
  HashTagKeys,
  type HashTagKeysOptions,
  type KeyBuilder,
  PlainKeys,
} from "../../src/keys.js";

const here = dirname(fileURLToPath(import.meta.url));

function findSpecDir(): string {
  const candidates = [process.env.RILLKIT_SPEC_DIR, resolve(here, "../../../../spec")].filter(
    (value): value is string => typeof value === "string" && value.length > 0,
  );
  for (const candidate of candidates) {
    try {
      if (readdirSync(resolve(candidate, "conformance")).length > 0) {
        return candidate;
      }
    } catch {
      // Try the next candidate.
    }
  }
  throw new Error(
    `cannot find the spec/ directory with the conformance vectors (tried: ${candidates.join(", ")})`,
  );
}

export const SPEC_DIR = findSpecDir();
export const VECTORS_DIR = resolve(SPEC_DIR, "conformance");
export const PROTOCOL_DIR = resolve(SPEC_DIR, "protocol", "v1");

export type JsonObject = Record<string, unknown>;

export function readJson(path: string): unknown {
  return JSON.parse(readFileSync(path, "utf8")) as unknown;
}

export function readVector(name: string): JsonObject {
  return object(readJson(resolve(VECTORS_DIR, name)), name);
}

export function cases(name: string): JsonObject[] {
  const value = readVector(name).cases;
  if (!Array.isArray(value)) {
    throw new Error(`${name} has no cases list`);
  }
  return value.map((item, index) => object(item, `${name}.cases[${index}]`));
}

export function vectorFiles(): string[] {
  return readdirSync(VECTORS_DIR)
    .filter((name) => name.endsWith(".json"))
    .sort();
}

export function caseId(value: JsonObject): string {
  const id = value.name ?? value.expect ?? value.expect_error;
  return String(id ?? "").slice(0, 80);
}

export function object(value: unknown, name: string): JsonObject {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`${name} must be an object`);
  }
  return value as JsonObject;
}

export function array(value: unknown, name: string): unknown[] {
  if (!Array.isArray(value)) {
    throw new Error(`${name} must be an array`);
  }
  return value;
}

export function string(value: unknown, name: string): string {
  if (typeof value !== "string") {
    throw new Error(`${name} must be a string`);
  }
  return value;
}

export function number(value: unknown, name: string): number {
  if (typeof value !== "number") {
    throw new Error(`${name} must be a number`);
  }
  return value;
}

export function boolean(value: unknown, name: string): boolean {
  if (typeof value !== "boolean") {
    throw new Error(`${name} must be a boolean`);
  }
  return value;
}

export function stringRecord(value: unknown, name: string): Record<string, string> {
  const record: Record<string, string> = {};
  for (const [key, item] of Object.entries(object(value, name))) {
    record[key] = string(item, `${name}.${key}`);
  }
  return record;
}

export function optionalStringRecord(value: unknown, name: string): Record<string, string> | null {
  return value === null || value === undefined ? null : stringRecord(value, name);
}

export function keyBuilderFromSpec(value: unknown): KeyBuilder {
  const spec = object(value, "builder");
  if (spec.layout === "plain") {
    return new PlainKeys();
  }
  if (spec.layout !== "hashtag") {
    throw new Error(`unknown builder layout ${JSON.stringify(spec.layout)}`);
  }
  const options: HashTagKeysOptions = {};
  if (spec.prefix !== undefined && spec.prefix !== null) {
    options.prefix = string(spec.prefix, "builder.prefix");
  }
  if (spec.tenant !== undefined) {
    options.tenant = spec.tenant === null ? null : string(spec.tenant, "builder.tenant");
  }
  return new HashTagKeys(options);
}
