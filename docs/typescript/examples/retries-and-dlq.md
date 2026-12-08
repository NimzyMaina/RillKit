# Retries and the DLQ

```ts
import { Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();
const jobs = new Stream<{ id: string; fail: boolean }>("jobs", { group: "g" });
const attempts = new Map<string, number>();

broker.subscribe(
  jobs,
  async (job, { message }) => {
    const count = (attempts.get(job.id) ?? 0) + 1;
    attempts.set(job.id, count);
    console.log("attempt", job.id, count, "delivery", message.deliveries);
    if (job.fail) {
      throw new Error("upstream is down");
    }
  },
  { maxRetries: 1, claimIdleMs: 100, blockMs: 50 },
);

await broker.publish(jobs, { id: "ok", fail: false });
await broker.publish(jobs, { id: "bad", fail: true });
await broker.start();
await new Promise((resolve) => setTimeout(resolve, 1200));
await broker.stop();

console.log("dlq", await broker.replayDlq(jobs));
```

The failing job runs twice, then moves to `jobs-dlq` with `x-error`, `x-original-id`,
`x-group` and `x-deliveries`. `replayDlq` moves it back; use `replayDlqEntries` to edit `data`
first.
