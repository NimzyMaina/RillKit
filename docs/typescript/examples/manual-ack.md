# Manual ack

With `AckPolicy.MANUAL`, RillKit never acknowledges for you. The handler decides.

```ts
import { AckPolicy, Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();
const tasks = new Stream<{ id: string }>("tasks", { group: "g" });

broker.subscribe(
  tasks,
  async (task, { message }) => {
    try {
      await doWork(task);
      await message.ack();
    } catch {
      message.nack();
    }
  },
  { ackPolicy: AckPolicy.MANUAL, claimIdleMs: 100, blockMs: 50 },
);

await broker.start();
await broker.publish(tasks, { id: "a" });
await new Promise((resolve) => setTimeout(resolve, 500));
await broker.stop();
```

Returning without acking leaves the message pending. A crash after `ack()` is at-most-once for
that attempt; a crash before it means a redelivery.
