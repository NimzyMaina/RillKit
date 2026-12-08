# Schema validation

A `Stream` can carry a [Standard Schema](https://standardschema.dev/) validator. It is optional
and adds no runtime dependency: any library that implements the standard works.

```ts
import { Stream, type Schema } from "rillkit";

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

const orders = new Stream<Order>("orders", {
  group: "billing",
  schema: orderSchema,
});
```

The validator runs after JSON decoding and before the handler. A failure becomes a `DecodeError`,
so the message goes straight to the DLQ and is never retried. Middleware and the `Message.body`
getter still see the decoded JSON, not the validated value.

A Zod/Valibot schema can be passed directly when its `~standard` validator is compatible. Keep
the schema in one place shared by producers and consumers; the wire format is still ordinary
JSON, and another SDK will not know about it.
