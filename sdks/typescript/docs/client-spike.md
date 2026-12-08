# node-redis compatibility spike

**Date:** 2026-12-08

**Client:** `redis` 6.4.0 (node-redis)

**Runtime:** Node.js 24.11.1

**Servers tested:** Redis 6.2.24, Redis 7.4.12, Valkey 7.2.4, Redis Cluster 7.4.12
(six nodes, three primaries, `scripts/test-cluster.sh redis 7101`).

The Python SDK uses redis-py/valkey-py, whose replies are already normalised. Node's client has
its own reply shapes and connection behaviour. The adapter in `src/clients.ts` owns every
difference; the rest of the SDK must not import node-redis types.

## Live findings

### Reply shapes

- `xAdd` returns the entry id as a string. `TRIM: { strategy: "MAXLEN", strategyModifier: "~",
  threshold }` works as expected.
- `xReadGroup(group, consumer, [{ key, id: ">" }], { COUNT, BLOCK })` returns
  `[{ name, messages: [{ id, message: { field: value } }] }]`, or `null` on a timeout.
- `xPendingRange(key, group, "-", "+", count, { IDLE })` returns
  `[{ id, consumer, millisecondsSinceLastDelivery, deliveriesCounter }]`.
- `xClaim` of a live pending entry returns `[{ id, message: { field: value } }]`.
- `xClaimJustId` returns an array of ids for live and, on Redis 6.2, trimmed entries.

### Trimmed pending entries: a real version split

The same code must handle both behaviours:

| Server | `xClaim` on a trimmed entry | Pending after claim | Action |
| --- | --- | --- | --- |
| Redis 6.2.24 | `[null]` | The entry remains pending under the claiming consumer, deliveries incremented | `XACK` using the id from `XPENDING` |
| Redis 7.4.12 | `[]` | The entry is removed from the PEL | Nothing |
| Valkey 7.2.4 | `[]` | The entry is removed from the PEL | Nothing |
| Redis Cluster 7.4.12 | `[]` | The entry is removed from the PEL | Nothing |

`XRANGE <key> <id> <id>` is empty in every case, confirming the entry itself was trimmed.

Implementation rule:

1. Keep the ids and delivery counts from `XPENDING`.
2. Call `XCLAIM` with those ids.
3. For every requested id that did **not** come back as a live message, run
   `XRANGE <key> <id> <id>`.
4. If the range is empty, the entry was trimmed: `XACK` the id and skip it. On Redis 7+ the
   `XACK` is a harmless no-op because `XCLAIM` already removed it; on Redis 6.2 it is required.
5. If the range is not empty, the entry exists but was not claimed (a race with another
   consumer): skip it without acknowledging it.

Do not map a `null` element to an id by position. The id set difference plus `XRANGE` is safe
across all four servers.

### Blocking reads and shutdown

`withAbortSignal(signal)` did **not** interrupt a blocking `XREADGROUP`:

```text
BLOCK 5000, abort() after 200 ms  -> returned null after ~5.08 s
```

`disconnect()` on the blocked client unblocks it in about 200 ms:

```text
disconnect() after 200 ms -> rejected with "Disconnects client" after ~202 ms
```

Implementation rule:

- A graceful stop waits at most `blockMs` for the in-flight read to return.
- A hard/forced stop calls `disconnect()` on the lane's client to unblock it immediately.
- Do not rely on `abortSignal` to unblock a blocking command.

### Cluster transactions and pipelines

- `cluster.watch` is **not exposed** by node-redis 6.4.0. There is no direct `WATCH` on the
  cluster client.
- `cluster.multi().exec()` works when every key shares a slot:
  `["OK", 1]`.
- `cluster.multi().exec()` with keys in different slots fails with
  `Too many Cluster redirections`.
- `execAsPipeline()` does **not** split work across slots: cross-slot use failed with
  `MOVED ...`.
- Standalone `WATCH` + `MULTI`/`EXEC` works when the keys share a slot.

Implementation rules:

- Same-slot atomic operations (DLQ move, replay) use `multi().exec()` on standalone and on a
  cluster when the keys share a slot.
- Cross-slot operations use ordered individual commands, never `execAsPipeline`.
- On a cluster, control-plane directive dedup plus state write cannot use `WATCH`. Use the
  ordered fallback: `SET <dedup> 1 NX EX 60`, then `HSET <state>`. The state write is
  idempotent; document the small crash window rather than requiring Lua. Lua is not in the
  tenant ACL, so it cannot be a required path.
- Non-atomic batches that may cross slots use `Promise.all` on the shared client, which routes
  each command independently.

### Sharded Pub/Sub

`cluster.sPublish(channel, message)` and `cluster.duplicate().sSubscribe(channel, listener)`
work on Redis Cluster 7.4. The duplicate subscriber received `hello`; `sPublish` returned 1.
The subscriber client must be a separate connection.

### Tenant ACL

With the exact tenant rule from `spec/control-plane.md` 4.4 on standalone Redis 7.4, node-redis
6.4.0 completed a full basic lifecycle with both `disableClientInfo: false` and
`disableClientInfo: true`:

```text
XADD, XGROUP CREATE, XREADGROUP, XPENDING, XINFO GROUPS, XACK,
SET EX, EXISTS, ZADD, ZRANGEBYSCORE, PUBLISH, DEL
```

No errors and an empty `ACL LOG`. node-redis does not use `INFO` for a readiness check. The
cluster ACL pass is still pending.

### Connection duplication

`client.duplicate()` creates an independent connection and works for blocking reads and
Pub/Sub subscribers. A duplicated cluster client still needs live measurement: expect one
connection per node per duplicate.

## Integration coverage

The Phase 1/3 data-plane suite (22 tests) passes on Redis 6.2.24, Redis 7.4.12, Valkey 8
(7.2.4), a Redis 7.4 cluster and a Valkey cluster. It covers publish, consume, retries, every ack
policy, rejects, explicit nack, the DLQ, replay with replacement data, `MAXLEN`, lanes and
`activeWorkers`, idle timeout (including the block clamp and in-flight guard), `NOGROUP`
recovery, `Broker.run` shutdown, a trimmed pending entry (the Redis 6.2 `[null]` path),
`Idempotent`, trace propagation and optional Standard Schema validation.

The tenant ACL suite adds three tests: a full worker as the documented tenant user (including
heartbeats, retries, DLQ, `activeWorkers` and replay), a managed control-plane worker under the
same rule, and a check that another tenant's keys are unreadable. It passes on standalone and
cluster, Redis and Valkey. ACL tests need Redis 7+ or Valkey 8 because the rule includes sharded
Pub/Sub commands.

The control-plane suite adds three tests: control-off writes no state/node keys, a `valkey`
worker obeys pause/resume, concurrency, polling, maintenance and draining directives from a
second control client (with heartbeats, telemetry and duplicate-directive ACKs), and opt-in log
capture plus trace records are written and read back.

The Relay suite adds two tests against a fake WebSocket server: HELLO/WELCOME, telemetry,
directive ACK, LOGS/TRACE/MESSAGES responses, and reconnect after the socket closes.

The Python interop suite (3 tests) passes on standalone and cluster: TypeScript publishes and
Python consumes, Python publishes and TypeScript consumes, and Python writes a DLQ entry that
TypeScript replays with replacement data before Python consumes the replay.

## Remaining live checks

- [ ] Connection counts for `concurrency: 1` and `2`, standalone and cluster, before and after
      a clean stop.
- [ ] `BUSYGROUP`/`NOGROUP` recovery under the tenant ACL (covered with the default user).
- [ ] `XADD` `MAXLEN ~` with a configured limit (exact `MAXLEN` is covered).

## Reproduction

```bash
docker run -d --rm --name rk-redis   -p 6390:6379 redis:7
docker run -d --rm --name rk-valkey -p 6391:6379 valkey/valkey:8
docker run -d --rm --name rk-redis62 -p 6392:6379 redis:6.2
./scripts/test-cluster.sh redis 7101

cd sdks/typescript
REDIS_URL=redis://localhost:6390/0 npm run spike:client
REDIS_URL=redis://localhost:6391/0 npm run spike:client
REDIS_URL=redis://localhost:6392/0 npm run spike:client
REDIS_CLUSTER_NODES=127.0.0.1:7101 npm run spike:cluster
```

The spike scripts use unique keys and delete them. They are development aids, not part of the
package's public surface.
