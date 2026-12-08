# Multiple workers

Consumers in one group share a stream. Start several processes with the same group and distinct
consumer names.

```ts
import { randomUUID } from "node:crypto";
import { Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();
const tasks = new Stream<{ n: number }>("tasks", { group: "g" });

broker.subscribe(
  tasks,
  async (task, { log }) => {
    log.info("worker %s handled %d", process.pid, task.n);
  },
  {
    consumer: `worker-${randomUUID().slice(0, 6)}`,
    concurrency: 2,
    blockMs: 1000,
  },
);

await broker.run();
```

`broker.activeWorkers(tasks)` lists both lanes of every live process. A clean stop removes them
immediately; a crash removes them when the heartbeat TTL expires.
