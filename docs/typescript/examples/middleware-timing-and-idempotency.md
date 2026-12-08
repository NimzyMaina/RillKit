# Timing and idempotency middleware

```ts
import { Broker, Idempotent, Stream } from "rillkit";
import type { Message, Middleware } from "rillkit";

class Timing implements Middleware {
  private readonly seen = new WeakMap<Message, number>();

  onReceive(message: Message): void {
    this.seen.set(message, performance.now());
  }

  afterProcessed(message: Message, error: unknown): void {
    const started = this.seen.get(message);
    if (started !== undefined) {
      console.log(message.id, "took", performance.now() - started, error ?? "ok");
    }
  }
}

const broker = Broker.fromEnv();
const orders = new Stream<{ requestId: string }>("orders", { group: "g" });

broker.use(new Timing());
broker.use(new Idempotent((message) => message.body.requestId));

broker.subscribe(orders, async (order) => {
  console.log("handling", order.requestId);
});
```

`Idempotent` checks the marker before the handler and writes it after a successful run. The
default TTL is seven days; pass a second argument to change it.
