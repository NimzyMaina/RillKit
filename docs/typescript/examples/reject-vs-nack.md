# Reject vs nack

Both stop the current attempt, but they mean opposite things.

| Call | Retried? | Ends up | Use it when |
| --- | --- | --- | --- |
| `message.nack()` | yes, after the retry wait | the DLQ when retries run out | the failure is temporary |
| `message.reject("reason")` | no | the DLQ now | the message can never succeed |

```ts
broker.subscribe(orders, async (order, { message }) => {
  if (!order.id) {
    message.reject("id is required");
    return;
  }
  if (!(await charge(order))) {
    message.nack();
  }
});
```

`RejectMessage` does the same as `reject()`:

```ts
import { RejectMessage } from "rillkit";

throw new RejectMessage("unknown customer");
```

The reason is stored in the DLQ entry's `x-error`, cut to 1000 Unicode code points.
