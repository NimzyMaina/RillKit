# Getting started

RillKit is an asynchronous library for [streams](https://redis.io/docs/latest/develop/data-types/streams/)
on Redis and Valkey, standalone or cluster. It reads messages from a stream, calls your async
handler, and takes care of acknowledging, retrying and dead-lettering.

## Install and connect

```bash
npm install rillkit
```

RillKit needs Node.js 22 or newer. You can connect with environment variables:

```bash
export RILLKIT_URL=redis://localhost:6379/0
```

`RILLKIT_URL`, `RILLKIT_HOST`/`RILLKIT_PORT`, `RILLKIT_USERNAME`, `RILLKIT_PASSWORD`,
`RILLKIT_MODE=cluster`, `RILLKIT_CLUSTER_NODES`, `RILLKIT_KEY_LAYOUT`, `RILLKIT_KEY_PREFIX` and
`RILLKIT_TENANT` are supported. `REDIS_*` names are the fallback, so an existing configuration
keeps working.

## Publish and consume

```ts [app.ts]
import { Broker, Stream } from "rillkit";

interface Order {
  id: number;
  total: number;
}

const broker = Broker.fromEnv();
const orders = new Stream<Order>("orders", { group: "billing" });

broker.subscribe(
  orders,
  async (order, context) => {
    console.log(context.message.id, order.id, order.total);
  },
  { blockMs: 1000 },
);

await broker.start(); // opens the connection and creates the group
await broker.publish(orders, { id: 1, total: 49.5 });
await broker.publish(orders, { id: 2, total: 12 });
await broker.run(); // resolves on SIGINT/SIGTERM or broker.stop()
```

`broker.run()` is the process entry point: it starts the consumers and returns after a clean
shutdown. `broker.start()` opens the connection; publishing before a `run()` needs it explicitly,
since node-redis does not connect until then. If you embed a worker in an application, use
`await broker.start()` and `await broker.stop()` yourself.

## Handler context

Handlers receive the decoded body and a context:

```ts
broker.subscribe(orders, async (order, { message, signal, log }) => {
  log.info("handling %s", message.id);
  await charge(order, { signal });
});
```

- `message` is a `Message`: `ack()`, `nack()`, `reject(reason)`, `deliveries`, `raw`, `id`.
- `signal` aborts when the broker stops. Pass it to fetch/database calls that support it.
- `log` is a capture-aware logger. Enable `captureLogs` on `Control` to store its records.

## Retries, the DLQ and ack policies

```ts
import { AckPolicy, RejectMessage } from "rillkit";

broker.subscribe(
  orders,
  async (order, { message }) => {
    if (order.total <= 0) {
      message.reject("bad total"); // DLQ immediately, never retried
      return;
    }
    if (!(await charge(order))) {
      message.nack(); // retry after claimIdleMs/backoff
    }
  },
  {
    ackPolicy: AckPolicy.NACK_ON_ERROR, // the default
    maxRetries: 3,
    claimIdleMs: 60_000,
    backoff: 2,
    maxBackoffMs: 15 * 60_000,
  },
);
```

A message that exhausts its retries is written to the stream's DLQ with `x-original-id`,
`x-stream`, `x-group`, `x-error` and `x-deliveries`. Move DLQ entries back with
`await broker.replayDlq(orders)` or `await broker.replayDlqEntries(orders, ids, data)`.

See the [Broker reference](/typescript/reference/broker) for every option.
