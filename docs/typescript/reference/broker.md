# Broker

```ts
import { Broker, Control, Stream } from "rillkit";

const broker = Broker.fromEnv();
const stream = new Stream("orders", { group: "billing" });

broker.subscribe(stream, async (body, context) => {
  // ...
});
```

## Construction

| Member | Description |
| --- | --- |
| `Broker.fromEnv(options?)` | Read `RILLKIT_*` / `REDIS_*` and `RILLKIT_CONFIG`. |
| `new Broker(options?)` | `url`, `client`, `settings`, `middlewares`, `keys`, `logger`, `control`. |
| `broker.client` | The node-redis client owned by the broker (or injected). |
| `broker.keys` | The active key builder. |
| `broker.control` | The `ControlPlane` after `start()` when control is enabled; otherwise `undefined`. |
| `broker.signal` | Aborts on `stop()`. |

## Lifecycle

| Method | Description |
| --- | --- |
| `start()` | Connect, create groups, hydrate control state and start consumer lanes. |
| `stop({timeoutMs, force})` | Stop lanes gracefully, finish in-flight work, close clients. |
| `run({signal, handleSignals, shutdownTimeoutMs})` | Start, wait for a signal or all subscribers, then stop. |
| `onStartup`, `afterStartup`, `onShutdown`, `afterShutdown` | Register lifecycle hooks. |

`run()` installs `SIGINT`/`SIGTERM` handlers by default; `start()` never does.

## Publishing

| Method | Description |
| --- | --- |
| `publish(stream, body, {maxlen, approximate})` | Add one entry, returning its id. |
| `publishMany(stream, bodies, options)` | Add several entries and return their ids. |
| `use(middleware)` | Register a middleware for publishes and consumed messages. |

Publish failures throw `PublishError`; they are never retried silently.

## Consuming

| Option | Default | Meaning |
| --- | --- | --- |
| `ackPolicy` | `NACK_ON_ERROR` | `NACK_ON_ERROR`, `ACK_ALWAYS`, `ACK_FIRST`, `MANUAL`. |
| `maxRetries` | `3` | `null` retries forever. |
| `claimIdleMs` | `60000` | How long before a pending message is claimed. |
| `backoff` | `1` | Idle-time multiplier per retry. |
| `maxBackoffMs` | `900000` | Cap on the retry wait. |
| `blockMs` | `5000` | Longest `XREADGROUP` block. |
| `count` | `10` | Batch size. |
| `concurrency` | `1` | Consumer lanes. |
| `consumer` | `<group>-<hostname>-<pid>` | Base consumer name. |
| `heartbeat` / `heartbeatTtl` | `true` / `60` | Registry heartbeat. |
| `groupStartId` | `"0"` | Start id for a new group. |
| `idleTimeout` | `null` | Stop after this many idle seconds. |
| `publishReturnTo` | none | Publish a non-null handler return value to these streams. |

`subscribe()` returns a `Subscriber` with `stop()`, `wait()`, `laneCount`, `laneConsumer(index)`
and counters used by telemetry.

## DLQ and registry

| Method | Description |
| --- | --- |
| `createGroup(stream, group, start)` | Create the stream and group; `false` if it already existed. |
| `activeWorkers(stream, group?)` | Consumer names with a live heartbeat. |
| `replayDlq(stream, count)` | Move up to `count` DLQ entries back. |
| `replayDlqEntries(stream, ids, data?)` | Replay chosen entries, optionally replacing `data`. |
| `deleteDlqEntries(stream, ids)` | Delete chosen DLQ entries. |
| `purgeDlq(stream)` | Delete the whole DLQ and return its length. |

## Common types

- `Stream<T>(name, {group, dlq, maxlen, codec, schema})`
- `Message<T>` with `body`, `raw`, `id`, `deliveries`, `ack()`, `nack()`, `reject()`
- `Control({mode, url, apiKey, nodeId, ...})`
- `AckPolicy`, `Idempotent`, `TraceContext`, `LogCapture`
- `HashTagKeys`, `PlainKeys`, `KeyBuilder`
