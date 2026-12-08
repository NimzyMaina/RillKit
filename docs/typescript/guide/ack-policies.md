# Ack policies

An ack policy decides what happens when a handler finishes.

| Policy | Handler returns | Handler raises |
| --- | --- | --- |
| `NACK_ON_ERROR` (default) | ack | nack: pending, retried later |
| `ACK_ALWAYS` | ack | ack: logged, never retried |
| `ACK_FIRST` | acked before the handler ran | acked before the handler ran |
| `MANUAL` | the handler's own `ack()`; otherwise pending | nack |

```ts
import { AckPolicy } from "rillkit";

broker.subscribe(orders, handler, {
  ackPolicy: AckPolicy.NACK_ON_ERROR,
});
```

## Inside a handler

```ts
broker.subscribe(orders, async (order, { message }) => {
  if (!order.id) {
    message.reject("id is required"); // straight to the DLQ, never retried
    return;
  }
  if (!(await charge(order))) {
    message.nack(); // leave pending; retry after claimIdleMs
    return;
  }
  await message.ack(); // needed under MANUAL; harmless elsewhere
});
```

- `ack()` removes the entry from the pending list.
- `nack()` leaves it pending. It is claimed again after the retry wait.
- `reject(reason)` skips the remaining retries and dead-letters it after the handler returns.

The control-flow exceptions work under every policy:

```ts
import { AckMessage, NackMessage, RejectMessage } from "rillkit";

throw new AckMessage();      // acknowledge and stop
throw new NackMessage();     // retry
throw new RejectMessage("bad input"); // DLQ now
```

A decode or schema-validation failure is also dead-lettered immediately; it is never retried.
