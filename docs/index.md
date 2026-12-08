---
layout: page
pageClass: rill-landing
title: RillKit
titleTemplate: Redis and Valkey streams for Python and TypeScript
description: Publish and consume Redis and Valkey streams in Python and TypeScript, on one server or a cluster, with consumer groups, retries, a dead-letter queue, ack policies and middleware, plus an optional control plane and dashboard to steer every worker and trace each message across streams.
---

<RillHero />

<RillConnect>
<template #publish>

```python [publish.py]
from rillkit import Broker

broker = Broker.from_env()  # reads RILLKIT_URL

broker.publish("orders", {"id": 1, "total": 42.5})
```

</template>
<template #publish-ts>

```ts [publish.ts]
import { Broker } from "rillkit";

const broker = Broker.fromEnv();

await broker.start();
try {
  await broker.publish("orders", { id: 1, total: 42.5 });
} finally {
  await broker.stop();
}
```

</template>
<template #consume>

```python [worker.py]
from rillkit import AckPolicy, Broker, Message, Stream

broker = Broker.from_env()  # reads RILLKIT_URL

@broker.subscribe(
    Stream("orders", group="workers"),
    ack_policy=AckPolicy.NACK_ON_ERROR,
    max_retries=3,
)
def handle(order: dict, msg: Message):
    if order["total"] <= 0:
        msg.reject("bad total")  # straight to the DLQ
        return
    if not charge(order):
        msg.nack()  # try again after a backoff

broker.run()
```

</template>
<template #consume-ts>

```ts [worker.ts]
import { AckPolicy, Broker, Stream } from "rillkit";

type Order = { id: number; total: number };

const broker = Broker.fromEnv();
const orders = new Stream<Order>("orders", { group: "workers" });

broker.subscribe(
  orders,
  async (order, { message }) => {
    if (order.total <= 0) {
      message.reject("bad total");
      return;
    }
    if (!(await charge(order))) message.nack();
  },
  { ackPolicy: AckPolicy.NACK_ON_ERROR, maxRetries: 3 },
);

await broker.run();
```

</template>
</RillConnect>

<RillControl />

<RillFlow />

<RillBefore>
<template #before>

```python [consumer_raw.py]
import json

import redis

r = redis.Redis.from_url("redis://localhost:6379/0", decode_responses=True)
try:
    r.xgroup_create("orders", "workers", id="0", mkstream=True)
except redis.ResponseError as e:
    if "BUSYGROUP" not in str(e):
        raise

while True:
    for _, entries in r.xreadgroup("workers", "web1", {"orders": ">"}, count=10, block=5000) or []:
        for entry_id, fields in entries:
            try:
                charge(json.loads(fields["data"]))
                r.xack("orders", "workers", entry_id)
            except Exception as e:
                print("failed:", e)  # and then?
```

</template>
<template #before-ts>

```ts [consumer_raw.ts]
import { createClient } from "redis";

const r = createClient({ url: "redis://localhost:6379/0" });
await r.connect();
await r.xGroupCreate("orders", "workers", "0", { MKSTREAM: true });

while (true) {
  const streams = await r.xReadGroup("workers", "web1", [{ key: "orders", id: ">" }], {
    COUNT: 10,
    BLOCK: 5000,
  });
  for (const stream of streams ?? []) {
    for (const entry of stream.messages) {
      try {
        await charge(JSON.parse(entry.message.data));
        await r.xAck("orders", "workers", entry.id);
      } catch (error) {
        console.error("failed", error); // and then?
      }
    }
  }
}
```

</template>
<template #after>

```python [worker.py]
from rillkit import Broker, Stream

broker = Broker.from_env()

@broker.subscribe(Stream("orders", group="workers"))
def handle(order: dict):
    charge(order)

broker.run()
```

</template>
<template #after-ts>

```ts [worker.ts]
import { Broker, Stream } from "rillkit";

const broker = Broker.fromEnv();

broker.subscribe(
  new Stream("orders", { group: "workers" }),
  async (order) => charge(order),
);

await broker.run();
```

</template>
</RillBefore>


<RillSpec />

<RillRedis />

<RillStart />
