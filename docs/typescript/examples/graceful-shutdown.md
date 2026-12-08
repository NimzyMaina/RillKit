# Graceful shutdown

`broker.run()` handles `SIGINT` and `SIGTERM`: it finishes the message in flight, runs the
shutdown hooks and closes the clients. A second signal forces the lane connections closed.

```ts
import { Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();
const orders = new Stream<{ id: number }>("orders", { group: "g" });

broker.subscribe(orders, async (order, { signal }) => {
  await charge(order, { signal });
});

broker.onShutdown(async () => {
  await flushMetrics();
});

await broker.run({ shutdownTimeoutMs: 15_000 });
```

Set `handleSignals: false` and pass your own `AbortSignal` when a supervisor owns the lifecycle:

```ts
const controller = new AbortController();
const running = broker.run({ signal: controller.signal, handleSignals: false });

// elsewhere
controller.abort();
await running;
```

A handler that respects `signal` can stop early instead of delaying the shutdown.
