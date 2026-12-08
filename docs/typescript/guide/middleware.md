# Middleware

Middleware adds behaviour around every message without touching handlers. It can run before
decoding (`onReceive`), wrap the handler (`consumeScope`), wrap publishes (`publishScope`), and
run after processing (`afterProcessed`).

```ts
import type { Middleware, Message } from "rillkit";

class Timing implements Middleware {
  onReceive(message: Message): void {
    (message as Message & { started?: number }).started = performance.now();
  }

  afterProcessed(message: Message, error: unknown): void {
    const started = (message as Message & { started?: number }).started;
    if (started !== undefined) {
      console.log(message.id, performance.now() - started, error);
    }
  }
}

broker.use(new Timing());
```

Middleware instances are shared by every message. Keep per-message state on the `Message` or in
an `AsyncLocalStorage`, never on the instance.

Order: `onReceive` runs in registration order, then `consumeScope` wraps the handler
outermost-first, then `afterProcessed` runs in registration order.

## Built in

### `Idempotent`

```ts
import { Idempotent } from "rillkit";

broker.use(
  new Idempotent((message) => (message.body as { requestId: string }).requestId),
);
```

The marker is written after a successful handler and expires after seven days by default. A
duplicate delivery is acknowledged without running the handler again.

### `TraceContext`

```ts
import { TraceContext } from "rillkit";

broker.use(new TraceContext());
```

It reads the entry's W3C `traceparent`, opens a child span for the handler, and adds a child
`traceparent` to every publish inside the handler. Use `withTraceparent()` around an HTTP
request to start a trace from an incoming header.

### `LogCapture`

```ts
import { LogCapture } from "rillkit";

broker.use(new LogCapture());
```

It stores logs written through the handler context's `log` in the per-message log key. This is
opt-in because logs often contain payloads. `new LogCapture({ redact })` can rewrite or drop
records before they are written.

## Publishing middleware

```ts
import type { Middleware, PublishCommand } from "rillkit";

class AddHeader implements Middleware {
  publishScope(
    next: (command: PublishCommand) => Promise<string>,
    command: PublishCommand,
  ): string | Promise<string> {
    command.headers["x-tenant"] = "t-42";
    return next(command);
  }
}
```

Names beginning with `x-` are reserved for RillKit's DLQ context.
