# Basic worker

```ts
import { Broker, Stream } from "rillkit";

interface Order {
  id: number;
  total: number;
}

const broker = Broker.fromEnv();
const orders = new Stream<Order>("orders", { group: "billing" });

broker.subscribe(
  orders,
  async (order, { message }) => {
    console.log("billing", message.id, order.id, order.total);
  },
  { blockMs: 1000 },
);

await broker.start();
await broker.publish(orders, { id: 1, total: 49.5 });
await broker.publish(orders, { id: 2, total: 12 });
await broker.run();
```

Run it with `RILLKIT_URL=redis://localhost:6379/0 npx tsx worker.ts`. The first run creates the
`billing` group and processes both orders. Later runs only process new entries for the group.
