import { describe, expect, it } from "vitest";

import type { RedisLike, RedisMultiLike } from "../../src/clients.js";
import { sameSlot } from "../../src/clients.js";
import { writeState } from "../../src/control/control-plane.js";

interface Calls {
  main: string[];
  node: string[];
}

function fakeNode(calls: Calls, exists = 0): RedisLike {
  const transaction = (): RedisMultiLike => {
    const queued: string[] = [];
    const tx: RedisMultiLike = {
      set(key: string, value: string) {
        queued.push(`set ${key}=${value}`);
        return tx;
      },
      hSet(key: string) {
        queued.push(`hSet ${key}`);
        return tx;
      },
      exec: async () => {
        calls.node.push(`exec ${queued.join(" ")}`);
        return ["OK", 1];
      },
      xAdd: () => tx,
      xAck: () => tx,
      xDel: () => tx,
      execAsPipeline: async () => [],
    };
    return tx;
  };
  return {
    watch: async (key: string) => {
      calls.node.push(`watch ${key}`);
    },
    unwatch: async () => {
      calls.node.push("unwatch");
    },
    exists: async () => exists,
    multi: transaction,
  } as unknown as RedisLike;
}

function fakeCluster(calls: Calls, withNode = true): RedisLike {
  return {
    slots: [],
    ...(withNode
      ? {
          getNodeClientForKey: async (key: string) => {
            calls.main.push(`nodeFor ${key}`);
            return fakeNode(calls);
          },
        }
      : {}),
    set: async (key: string) => {
      calls.main.push(`set ${key}`);
      return "OK";
    },
    hSet: async (key: string) => {
      calls.main.push(`hSet ${key}`);
      return 1;
    },
  } as unknown as RedisLike;
}

describe("control-plane state write", () => {
  it("commits dedup and state through the slot's node on a cluster", async () => {
    const calls: Calls = { main: [], node: [] };
    const client = fakeCluster(calls);
    const applied = await writeState(client, "rk:{:}:dedup:dir-1", "rk:{:}:state:global", {
      state: "PAUSED",
    });

    expect(applied).toBe(true);
    expect(calls.main).toEqual(["nodeFor rk:{:}:dedup:dir-1"]);
    expect(calls.node).toEqual([
      "watch rk:{:}:dedup:dir-1",
      "exec set rk:{:}:dedup:dir-1=1 hSet rk:{:}:state:global",
      "unwatch",
    ]);
  });

  it("does not write when the directive id was already recorded", async () => {
    const calls: Calls = { main: [], node: [] };
    const node = fakeNode(calls, 1);
    const client = {
      slots: [],
      getNodeClientForKey: async () => node,
    } as unknown as RedisLike;

    expect(await writeState(client, "rk:{:}:dedup:dir-1", "rk:{:}:state:global", {})).toBe(false);
    expect(calls.node).toEqual(["watch rk:{:}:dedup:dir-1", "unwatch"]);
  });

  it("falls back to the ordered write when the keys cannot share a slot", async () => {
    const dedup = "rk:{dedup}:dedup:dir-1";
    const state = "rk:{state}:state:global";
    expect(sameSlot(dedup, state)).toBe(false);

    const calls: Calls = { main: [], node: [] };
    const client = fakeCluster(calls);
    expect(await writeState(client, dedup, state, { state: "PAUSED" })).toBe(true);
    expect(calls.main).toEqual([`set ${dedup}`, `hSet ${state}`]);
    expect(calls.node).toEqual([]);
  });

  it("falls back when a cluster client cannot hand out a slot connection", async () => {
    const calls: Calls = { main: [], node: [] };
    const client = fakeCluster(calls, false);
    expect(await writeState(client, "rk:{:}:dedup:dir-1", "rk:{:}:state:global", {})).toBe(true);
    expect(calls.main).toEqual(["set rk:{:}:dedup:dir-1", "hSet rk:{:}:state:global"]);
  });
});
