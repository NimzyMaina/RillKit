# Middleware

```ts
import type { Message, Middleware, PublishCommand } from "rillkit";

class Timing implements Middleware {
  onReceive(message: Message): void {}
  consumeScope(next: () => Promise<void>): Promise<void> {
    return next();
  }
  publishScope(
    next: (command: PublishCommand) => Promise<string>,
    command: PublishCommand,
  ): string | Promise<string> {
    return next(command);
  }
  afterProcessed(message: Message, error: unknown): void {}
}
```

| Hook | Runs |
| --- | --- |
| `onReceive` | First, before decoding or the handler. |
| `consumeScope` | Wraps the handler. Call `next()` to continue. |
| `publishScope` | Wraps every publish, including handler return values. |
| `afterProcessed` | Last, with the handler error if any. |

`Idempotent`, `TraceContext` and `LogCapture` are built-in implementations. Add middleware with
`broker.use()` or per subscription with `subscribe(..., { middlewares: [...] })`.
