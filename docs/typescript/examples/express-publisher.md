# Express publisher

A web process only needs a broker for publishing; it never starts consumers.

```ts
import express from "express";
import { Broker, Stream } from "rillkit";

const app = express();
const broker = Broker.fromEnv();
const orders = new Stream<{ id: number; total: number }>("orders");
await broker.start();

app.post("/orders", express.json(), async (request, response) => {
  const id = await broker.publish(orders, request.body);
  response.status(202).json({ id });
});

const server = app.listen(3000);

process.on("SIGTERM", async () => {
  server.close();
  await broker.stop();
});
```

A web request should not wait for the downstream work. Publish and return; a worker handles the
slow part with retries and a DLQ. `broker.start()` with no subscribers only connects and is cheap.
