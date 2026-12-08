# Publishing

## `publish`

```ts
import { Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();
const orders = new Stream<{ id: number; total: number }>("orders");

await broker.start();
const id = await broker.publish(orders, { id: 1, total: 42.5 });
```

`start()` opens the connection (and is what `run()` calls for you); call `broker.stop()` when the
publisher is done so the process can exit. `publish` returns the stream entry id. Failures throw
`PublishError`; they are never retried silently. A `Stream` can carry a default `maxlen`;
`publish` can override it.

```ts
await broker.publish(orders, { id: 2, total: 10 }, { maxlen: 100_000 });
```

Trimming uses `MAXLEN ~` by default. Pass `{ approximate: false }` for exact trimming.

## Batches

```ts
const ids = await broker.publishMany(
  orders,
  [{ id: 3, total: 5 }, { id: 4, total: 7 }],
  { maxlen: 100_000 },
);
```

All bodies are encoded before anything is sent. A pipeline failure throws `PublishError`; some
entries may already have reached Redis, as with any batch write.

## Bodies and headers

The default `JsonCodec` writes `JSON.stringify(body)` into `data`. A custom codec can encode and
decode another representation:

```ts
import type { Codec } from "rillkit";

const text: Codec<string> = {
  encode: (body) => body,
  decode: (raw) => raw,
};

const notes = new Stream<string>("notes", { codec: text });
```

Middleware can add headers through `PublishCommand.headers`. Names beginning with `x-` are
reserved for RillKit's DLQ context.

## Publishing from a handler

Return a value from a handler to publish it to another stream:

```ts
broker.subscribe(
  "orders.raw",
  async (order) => enrich(order),
  { publishReturnTo: "orders.enriched" },
);
```

The returned value only publishes when it is not `null` or `undefined`. A publish failure is
treated as a handler failure, so the message is retried under the active ack policy.

## Ordering

A stream is ordered, but a consumer group with several consumers only preserves order within one
consumer. If order matters, use one lane or route a business key to one stream.

Next: [Consuming](/typescript/guide/consuming).
