# Redis and Valkey Cluster

RillKit runs on Redis Cluster and Valkey Cluster with the same handlers, retries, DLQ and
middleware as on one server.

```bash
export RILLKIT_MODE=cluster
export RILLKIT_CLUSTER_NODES=127.0.0.1:7000,127.0.0.1:7001
```

or:

```ts
const broker = new Broker({
  settings: new Settings({
    mode: "cluster",
    clusterNodes: ["127.0.0.1:7000", "127.0.0.1:7001"],
  }),
});
```

Cluster mode only supports database 0. Use `rediss://` or `RILLKIT_SSL=1` for TLS.

## Hash-tagged keys

Use `HashTagKeys` so a stream, its DLQ, heartbeat and idempotency markers share one slot:

```ts
import { HashTagKeys } from "rillkit";

const broker = new Broker({
  keys: new HashTagKeys({ prefix: "shop", tenant: "t-42" }),
});
```

A tenant or key prefix in `Settings` implies this layout; it is also the default on a cluster.
Then the DLQ move and replay can be one transaction. Without a shared slot, the library uses the
safe ordered fallback: add first, acknowledge or delete second. Before a transaction the
destination is checked with `XLEN`, because Redis runs every `MULTI` command even when one fails;
a destination of the wrong type raises instead of letting the paired `XACK`/`XDEL` lose the entry.

## Connections

A blocking `XREADGROUP` occupies its connection, so each lane has its own duplicated client. On a
cluster, a duplicated client connects to every node, so `concurrency` lanes cost roughly
`lanes × nodes` connections. Keep `concurrency` deliberate on large clusters.

Sharded Pub/Sub is used for control-plane wakeups; the channels carry the tenant's control tag, so
a tenant only wakes its own shard.

## Cluster limitations

- No `WATCH` on the node-redis cluster client; control directive dedup uses the ordered
  `SET NX` + `HSET` fallback.
- A cross-slot `MULTI` fails. The SDK never puts unrelated keys in one transaction.
- Listening for keys is never used. Consumers and nodes are discovered through sorted-set
  registries.
