# Migrating from raw node-redis

Here is the consumer loop many teams write first:

```ts
import { createClient } from "redis";

const client = createClient({ url: "redis://localhost:6379" });
await client.connect();
await client.xGroupCreate("orders", "workers", "0", { MKSTREAM: true });

while (true) {
  const streams = await client.xReadGroup(
    "workers",
    "web1",
    [{ key: "orders", id: ">" }],
    { COUNT: 10, BLOCK: 5000 },
  );
  for (const stream of streams ?? []) {
    for (const entry of stream.messages) {
      try {
        await charge(JSON.parse(entry.message.data));
        await client.xAck("orders", "workers", entry.id);
      } catch (error) {
        console.error("failed", error); // and then?
      }
    }
  }
}
```

It works until the first failure. RillKit adds the group setup, claims stuck entries, retries with
backoff, dead-letters exhausted messages, heartbeats and a clean shutdown:

```ts
import { Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();

broker.subscribe(
  new Stream("orders", { group: "workers" }),
  async (order) => {
    await charge(order);
  },
  { blockMs: 5000 },
);

await broker.run();
```

The wire format stays a JSON string in the `data` field, so a raw publisher and a RillKit worker
can share the stream while you migrate.
