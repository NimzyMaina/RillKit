# Stream

```ts
import { Stream } from "rillkit";

const orders = new Stream<Order>("orders", {
  group: "billing",
  dlq: "orders-dead",
  maxlen: 100_000,
  codec: new JsonCodec<Order>(),
  schema: orderSchema,
});
```

| Option | Meaning |
| --- | --- |
| `name` | Logical stream name. Required. |
| `group` | Consumer group. Consumers need one; `subscribe` can also take `group`. |
| `dlq` | Custom DLQ name. Defaults to `<name>-dlq`. |
| `maxlen` | Default `MAXLEN` for publishes to this stream. |
| `codec` | Encodes/decodes the `data` field. Defaults to `JsonCodec`. |
| `schema` | Optional Standard Schema validator run before the handler. |

`stream.dlqName` returns the resolved DLQ name. `asStream("orders")` converts a string to a
`Stream` when you do not need options.
