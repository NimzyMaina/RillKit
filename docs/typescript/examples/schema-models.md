# Schema validation

```ts
import { Broker, type Schema, Stream } from "rillkit";

interface Order {
  id: number;
  total: number;
}

const orderSchema: Schema<Order> = {
  "~standard": {
    validate(value) {
      const order = value as Partial<Order>;
      return typeof order.id === "number" && typeof order.total === "number"
        ? { value: order as Order }
        : { issues: [{ message: "id and total are required" }] };
    },
  },
};

const broker = Broker.fromEnv();
const orders = new Stream<Order>("orders", { group: "g", schema: orderSchema });

broker.subscribe(orders, async (order) => {
  console.log(order.id, order.total);
});
```

An invalid body becomes a `DecodeError`, skips the handler and goes to the DLQ. A Zod or Valibot
schema can be passed when it implements the Standard Schema `~standard.validate` contract.
