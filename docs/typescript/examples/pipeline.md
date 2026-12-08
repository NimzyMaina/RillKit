# Two-stage pipeline

A handler returns a value and `publishReturnTo` sends it to the next stream.

```ts
import { Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();
const raw = new Stream<{ text: string }>("orders.raw", { group: "extract" });
const enriched = new Stream<{ order: unknown }>("orders.enriched", { group: "enrich" });

broker.subscribe(
  raw,
  async (body) => ({ order: parse(body.text) }),
  { publishReturnTo: enriched, blockMs: 50, claimIdleMs: 50 },
);

broker.subscribe(
  enriched,
  async (body, { message }) => {
    console.log("enriched", message.id, body.order);
  },
  { blockMs: 50, claimIdleMs: 50 },
);

await broker.start();
await broker.publish(raw, { text: '{"id":1}' });
await new Promise((resolve) => setTimeout(resolve, 500));
await broker.stop();
```

The publish happens inside the handler's processing scope. If publishing fails, the message is
handled as a failure under the active ack policy.
