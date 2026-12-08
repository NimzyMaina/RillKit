/** Validation and pure planning for control-plane directives (spec 2.1, 2.2, 5.2). */
import { Buffer } from "node:buffer";

import { escapePlain, type KeyBuilder } from "../keys.js";
import { Stream } from "../stream.js";

export const STATES = ["RUNNING", "PAUSED", "MAINTENANCE", "DRAINING"] as const;
export type WorkerState = (typeof STATES)[number];

export const SCOPES = ["global", "stream", "node"] as const;
export type DirectiveScope = (typeof SCOPES)[number];

export const COMMANDS = [
  "SET_STATE",
  "SET_CONCURRENCY",
  "SET_POLL_CONFIG",
  "MAINTENANCE_ON",
  "MAINTENANCE_OFF",
  "EXECUTE_REPLAY",
  "DELETE_DLQ",
  "CREATE_STREAM",
] as const;
export type DirectiveCommand = (typeof COMMANDS)[number];

export const ACTIONS = ["EXECUTE_REPLAY", "DELETE_DLQ", "CREATE_STREAM"] as const;
export type ActionCommand = (typeof ACTIONS)[number];
export type StateCommand = Exclude<DirectiveCommand, ActionCommand>;

export const MAX_IDS = 1000;
export const MAX_DATA_BYTES = 1024 * 1024;
export const MAX_REPLAY_COUNT = 100_000;
export const MAX_CONCURRENCY = 256;
export const MAX_BLOCK_MS = 600_000;
export const MAX_BATCH_SIZE = 10_000;

const RANK: Readonly<Record<WorkerState, number>> = {
  RUNNING: 0,
  PAUSED: 1,
  MAINTENANCE: 2,
  DRAINING: 3,
};

const TUNABLES = {
  concurrency: MAX_CONCURRENCY,
  block_ms: MAX_BLOCK_MS,
  batch_size: MAX_BATCH_SIZE,
} as const;

type Tunable = keyof typeof TUNABLES;

const ENTRY_ID = /^[0-9]+-[0-9]+$/;

/** The directive is malformed or names something that does not exist. */
export class DirectiveError extends Error {
  override readonly name = "DirectiveError";
}

export interface Desired {
  state: WorkerState;
  concurrency: number | null;
  blockMs: number | null;
  batchSize: number | null;
}

export interface DirectiveTarget {
  stream: string | null;
  group: string | null;
}

export interface StatePlan {
  cmd: StateCommand;
  key: string;
  channel: string;
  fields: Record<string, string>;
  target: DirectiveTarget;
}

export interface ActionPlan {
  cmd: ActionCommand;
  stream: string;
  group: string;
  action: Record<string, unknown>;
}

export type DirectivePlan = StatePlan | ActionPlan;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function hasValue(value: unknown): boolean {
  return value !== undefined && value !== null;
}

/**
 * Parse a directive parameter: a JSON integer from 1 to `top`. With `strings`, values read from
 * a state hash may be ASCII digits too. Booleans, floats and anything else are refused.
 */
function positive(value: unknown, name: string, top: number, strings = false): number {
  let number: number;
  if (typeof value === "number" && Number.isInteger(value)) {
    number = value;
  } else if (strings && typeof value === "string" && /^[0-9]+$/.test(value)) {
    number = Number(value);
  } else {
    throw new DirectiveError(`${name} must be an integer`);
  }
  if (number < 1 || number > top) {
    throw new DirectiveError(`${name} must be between 1 and ${top}`);
  }
  return number;
}

/** A list of 1 to `MAX_IDS` stream entry ids, duplicates removed in order. */
function entryIds(value: unknown): string[] {
  if (!Array.isArray(value) || value.length < 1 || value.length > MAX_IDS) {
    throw new DirectiveError(`ids must be a list of 1 to ${MAX_IDS} entry ids`);
  }
  const ids: string[] = [];
  for (const item of value) {
    if (typeof item !== "string" || !ENTRY_ID.test(item)) {
      throw new DirectiveError(
        `${JSON.stringify(item)} is not a stream entry id like 1718000000000-0`,
      );
    }
    if (!ids.includes(item)) {
      ids.push(item);
    }
  }
  return ids;
}

function subSuffix(stream: string, group: string): string {
  return `:${escapePlain(stream)}:${group}`;
}

function optionalNonEmptyString(value: unknown, name: string): string | null {
  if (value === undefined || value === null) {
    return null;
  }
  if (typeof value !== "string" || value.length === 0) {
    throw new DirectiveError(`${name} must be a non-empty string`);
  }
  return value;
}

function isActionCommand(cmd: string): cmd is ActionCommand {
  return (ACTIONS as readonly string[]).includes(cmd);
}

/**
 * Combine the state hashes that apply to one subscription (`[stream, group]`), or to the node as
 * a whole without one. The most restrictive state wins; for each tunable the most specific valid
 * value wins. Invalid values are ignored, so a less specific scope's value applies.
 */
export function resolveDesired(
  globalState: Readonly<Record<string, string>> | null | undefined,
  streamState: Readonly<Record<string, string>> | null | undefined,
  nodeState: Readonly<Record<string, string>> | null | undefined,
  subscription: readonly [string, string] | null = null,
): Desired {
  const node = nodeState ?? {};
  const layers: Array<Readonly<Record<string, string>>> = [globalState ?? {}];
  if (subscription !== null) {
    layers.push(streamState ?? {});
  }
  layers.push(node);
  if (subscription !== null) {
    const suffix = subSuffix(subscription[0], subscription[1]);
    const specific: Record<string, string> = {};
    for (const [name, value] of Object.entries(node)) {
      if (name.endsWith(suffix)) {
        specific[name.slice(0, -suffix.length)] = value;
      }
    }
    layers.push(specific);
  }

  let state: WorkerState = "RUNNING";
  const values: Record<Tunable, number | null> = {
    concurrency: null,
    block_ms: null,
    batch_size: null,
  };

  for (const layer of layers) {
    const wanted = layer.state;
    if (wanted !== undefined && Object.hasOwn(RANK, wanted)) {
      const candidate = wanted as WorkerState;
      if (RANK[candidate] > RANK[state]) {
        state = candidate;
      }
    }
    for (const name of Object.keys(TUNABLES) as Tunable[]) {
      if (!Object.hasOwn(layer, name)) {
        continue;
      }
      try {
        values[name] = positive(layer[name], name, TUNABLES[name], true);
      } catch (error) {
        if (!(error instanceof DirectiveError)) {
          throw error;
        }
        // Invalid values are ignored, so a less specific scope wins.
      }
    }
  }

  return {
    state,
    concurrency: values.concurrency,
    blockMs: values.block_ms,
    batchSize: values.batch_size,
  };
}

/** Validate a directive and work out what applying it writes, without touching a server. */
export function planDirective(keys: KeyBuilder, directive: unknown): DirectivePlan {
  if (!isRecord(directive)) {
    throw new DirectiveError("a directive must be a JSON object");
  }

  const directiveId = directive.directive_id;
  if (typeof directiveId !== "string" || directiveId.length === 0) {
    throw new DirectiveError("directive_id is required");
  }

  const type = directive.type ?? "DIRECTIVE";
  if (type !== "DIRECTIVE") {
    throw new DirectiveError("type must be DIRECTIVE");
  }

  const cmd = directive.cmd;
  if (typeof cmd !== "string" || !(COMMANDS as readonly string[]).includes(cmd)) {
    throw new DirectiveError(
      `unknown cmd ${JSON.stringify(cmd)}, expected one of ${COMMANDS.join(", ")}`,
    );
  }

  const scopeValue = directive.scope ?? "global";
  if (typeof scopeValue !== "string" || !(SCOPES as readonly string[]).includes(scopeValue)) {
    throw new DirectiveError(
      `unknown scope ${JSON.stringify(scopeValue)}, expected one of ${SCOPES.join(", ")}`,
    );
  }
  const scope = scopeValue as DirectiveScope;

  const targetValue = directive.target ?? {};
  const paramsValue = directive.params ?? {};
  if (!isRecord(targetValue) || !isRecord(paramsValue)) {
    throw new DirectiveError("target and params must be objects");
  }

  const stream = optionalNonEmptyString(targetValue.stream, "target.stream");
  const group = optionalNonEmptyString(targetValue.group, "target.group");
  const nodeId = optionalNonEmptyString(targetValue.node_id, "target.node_id");
  if ((stream === null) !== (group === null)) {
    throw new DirectiveError("target needs both stream and group, or neither");
  }

  if (isActionCommand(cmd)) {
    if (stream === null || group === null) {
      throw new DirectiveError(`${cmd} needs target.stream and target.group`);
    }
    return { cmd, stream, group, action: planAction(cmd, paramsValue) };
  }

  let fields: Record<string, string> = {};
  if (cmd === "SET_STATE" || cmd === "MAINTENANCE_ON" || cmd === "MAINTENANCE_OFF") {
    const state =
      cmd === "MAINTENANCE_ON"
        ? "MAINTENANCE"
        : cmd === "MAINTENANCE_OFF"
          ? "RUNNING"
          : paramsValue.state;
    if (typeof state !== "string" || !(STATES as readonly string[]).includes(state)) {
      throw new DirectiveError(`state must be one of ${STATES.join(", ")}`);
    }
    fields.state = state;
  }
  if (cmd === "SET_CONCURRENCY") {
    fields.concurrency = String(positive(paramsValue.concurrency, "concurrency", MAX_CONCURRENCY));
  }
  if (cmd === "SET_CONCURRENCY" || cmd === "SET_POLL_CONFIG") {
    // Python's params.get("block_ms", params.get("poll_ms")): an explicit null does not fall
    // through to poll_ms.
    const block = Object.hasOwn(paramsValue, "block_ms")
      ? paramsValue.block_ms
      : paramsValue.poll_ms;
    if (hasValue(block)) {
      fields.block_ms = String(positive(block, "block_ms", MAX_BLOCK_MS));
    }
    if (hasValue(paramsValue.batch_size)) {
      fields.batch_size = String(positive(paramsValue.batch_size, "batch_size", MAX_BATCH_SIZE));
    }
    if (cmd === "SET_POLL_CONFIG" && Object.keys(fields).length === 0) {
      throw new DirectiveError("SET_POLL_CONFIG needs block_ms (or poll_ms) or batch_size");
    }
  }

  const target: DirectiveTarget = { stream, group };
  if (scope === "global") {
    return {
      cmd: cmd as StateCommand,
      key: keys.stateGlobal(),
      channel: keys.broadcastChannel(),
      fields,
      target,
    };
  }
  if (scope === "stream") {
    if (stream === null || group === null) {
      throw new DirectiveError("scope 'stream' needs target.stream and target.group");
    }
    return {
      cmd: cmd as StateCommand,
      key: keys.stateStream(new Stream(stream), group),
      channel: keys.broadcastChannel(),
      fields,
      target,
    };
  }
  if (nodeId === null) {
    throw new DirectiveError("scope 'node' needs target.node_id");
  }
  if (stream !== null && group !== null) {
    const suffix = subSuffix(stream, group);
    fields = Object.fromEntries(
      Object.entries(fields).map(([name, value]) => [`${name}${suffix}`, value]),
    );
  }
  return {
    cmd: cmd as StateCommand,
    key: keys.stateNode(nodeId),
    channel: keys.nodeChannel(nodeId),
    fields,
    target,
  };
}

function planAction(
  cmd: ActionCommand,
  params: Readonly<Record<string, unknown>>,
): Record<string, unknown> {
  if (cmd === "CREATE_STREAM") {
    const start = Object.hasOwn(params, "start") ? params.start : "$";
    if (start !== "$" && start !== "0") {
      throw new DirectiveError('start must be "$" (new messages only) or "0" (everything)');
    }
    return { start };
  }

  if (cmd === "DELETE_DLQ") {
    const all = params.all;
    const ids = params.ids;
    if (all === true && !hasValue(ids)) {
      return { all: true };
    }
    if (all === true) {
      throw new DirectiveError("DELETE_DLQ takes ids or all: true, not both");
    }
    if (hasValue(all) && all !== false) {
      throw new DirectiveError("all must be true");
    }
    if (!hasValue(ids)) {
      throw new DirectiveError("DELETE_DLQ needs ids or all: true");
    }
    return { ids: entryIds(ids) };
  }

  const given = (["count", "ids", "set_id"] as const).filter((name) => hasValue(params[name]));
  if (given.length > 1) {
    throw new DirectiveError("EXECUTE_REPLAY takes one of count, ids or set_id");
  }
  if (hasValue(params.data) && !given.includes("ids")) {
    throw new DirectiveError("data can only be given with ids");
  }
  if (given.includes("set_id")) {
    if (typeof params.set_id !== "string" || params.set_id.length === 0) {
      throw new DirectiveError("set_id must be a non-empty string");
    }
    return { set_id: params.set_id };
  }
  if (given.includes("ids")) {
    const ids = entryIds(params.ids);
    const data = params.data ?? {};
    if (!isRecord(data)) {
      throw new DirectiveError("data must map entry ids to new data");
    }
    const values: Record<string, string> = {};
    for (const [key, value] of Object.entries(data)) {
      if (!ids.includes(key)) {
        throw new DirectiveError(`data names ${JSON.stringify(key)}, which is not in ids`);
      }
      if (typeof value !== "string" || Buffer.byteLength(value, "utf8") > MAX_DATA_BYTES) {
        throw new DirectiveError("each data value must be a string of at most 1 MB");
      }
      values[key] = value;
    }
    return { ids, data: values };
  }
  const count = Object.hasOwn(params, "count") ? params.count : 100;
  return { count: positive(count, "count", MAX_REPLAY_COUNT) };
}
