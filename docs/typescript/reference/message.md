# Message

```ts
import type { Message } from "rillkit";

function inspect(message: Message<Order>) {
  return message.id;
}
```

| Member | Meaning |
| --- | --- |
| `id` | Stream entry id, `<milliseconds>-<sequence>`. |
| `stream` | The logical `Stream`. |
| `raw` | All entry fields as strings. |
| `body` | Decoded body. Throws `DecodeError` if missing or invalid. |
| `deliveries` | Delivery count, including the current delivery. |
| `consumer` | The consumer name that received the entry. |
| `key` | The physical stream key. |
| `acked` / `nacked` / `rejected` | Current control-flow state. |
| `error` | The handler error, when one was caught. |
| `traceparent` | The handler span's W3C header, set by `TraceContext`. |

## Methods

| Method | Effect |
| --- | --- |
| `ack()` | `XACK` the entry. Idempotent. |
| `nack()` | Leave the entry pending so it is retried. |
| `reject(reason?)` | Dead-letter it after the handler returns, skipping retries. |

`reject()` stores `reason` as `x-error`; `nack()` stores the handler error when retries run out.
The `Message` is passed to the handler in `context.message` and to middleware.
