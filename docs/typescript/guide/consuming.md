# Consuming

```ts
import { Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();
const orders = new Stream("orders", { group: "billing" });

broker.subscribe(orders, async (order, context) => {
  console.log(context.message.id, order);
});

await broker.run();
```

`subscribe` registers a handler and returns a `Subscriber`. Nothing consumes until `start()` or
`run()` runs.

## Handler arguments

The first argument is the decoded body. The second is the handler context:

| Member | Meaning |
| --- | --- |
| `message` | The `Message`: id, raw fields, delivery count, ack/nack/reject. |
| `signal` | Aborts when the broker stops. |
| `broker` | The owning broker. |
| `log` | A capture-aware logger. |

There is no signature introspection. A handler that only wants the message can ignore the body.

## Subscribe options

| Option | Default | Meaning |
| --- | --- | --- |
| `group` | stream's group | Consumer group; required somewhere. |
| `ackPolicy` | `NACK_ON_ERROR` | See [Ack policies](/typescript/guide/ack-policies). |
| `maxRetries` | `3` | `null` means unlimited. |
| `claimIdleMs` | `60_000` | Idle time before a pending entry is claimed. |
| `backoff` | `1` | Multiplier per retry. |
| `maxBackoffMs` | `900_000` | Cap on the claim wait. |
| `blockMs` | `5_000` | Longest `XREADGROUP` block. |
| `count` | `10` | Batch size. |
| `concurrency` | `1` | Number of lanes. |
| `consumer` | `<group>-<hostname>-<pid>` | Base consumer name. |
| `heartbeat` / `heartbeatTtl` | `true` / `60` | Consumer registry heartbeat. |
| `groupStartId` | `"0"` | Start id for a new group. |
| `idleTimeout` | `null` | Stop after this many idle seconds. |
| `publishReturnTo` | none | Publish a non-null handler return value. |

## Concurrency and ordering

Each lane is an independent async consumer loop with its own name: `worker`, `worker-1`, `worker-2`.
A lane processes one message at a time. Ordering is preserved inside a lane, not across lanes.

A CPU-bound handler blocks every lane on the Node event loop. For CPU work, run several processes
or move the work to `worker_threads`.

## Stopping

```ts
const subscriber = broker.subscribe(orders, handler);
await broker.start();

// later
subscriber.stop();
await subscriber.wait(); // resolves after the lane deregisters
```

`broker.stop()` stops every subscriber, waits for in-flight handlers and then closes the clients.
`broker.run()` installs SIGINT/SIGTERM handlers and resolves after a clean stop.

A blocked `XREADGROUP` can take up to `blockMs` to notice a stop. A forced stop disconnects the
lane clients.

## Idle workers

```ts
broker.subscribe(orders, handler, {
  idleTimeout: 30,
  blockMs: 5_000,
});
```

The subscriber stops all lanes after 30 seconds with no new work and nothing in flight. This is
for scale-to-zero workers; a message waiting for its retry does not count as activity.
