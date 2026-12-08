# Lifecycle

## Startup and shutdown

`start()`:

1. runs `onStartup` hooks;
2. connects the Redis/Valkey client and checks it;
3. creates the consumer groups;
4. hydrates control-plane state when enabled;
5. starts the consumer lanes and control listener/Relay;
6. runs `afterStartup` hooks.

`stop()`:

1. asks every lane to stop, then waits for in-flight messages;
2. stops the control plane and Relay;
3. runs `onShutdown` hooks;
4. closes the client;
5. runs `afterShutdown` hooks.

`stop()` is idempotent.

```ts
const broker = Broker.fromEnv();

broker.onStartup(() => console.log("connecting"));
broker.afterStartup(() => console.log("consuming"));
broker.onShutdown(() => console.log("draining"));
broker.afterShutdown(() => console.log("closed"));

await broker.start();
// ...
await broker.stop({ timeoutMs: 10_000 });
```

## `run`

```ts
await broker.run({
  handleSignals: true,
  shutdownTimeoutMs: 10_000,
});
```

`run()` starts the broker, waits until every subscriber stops or a signal arrives, then stops it.
It installs `SIGINT` and `SIGTERM` handlers by default; `start()` never does.

The first signal asks for a graceful stop. A second signal forces the lane clients to disconnect.
The promise resolves after cleanup. Pass your own `AbortSignal` when the application owns the
shutdown decision:

```ts
const controller = new AbortController();
const running = broker.run({ signal: controller.signal, handleSignals: false });

// later
controller.abort();
await running;
```

`broker.signal` aborts when the broker stops; pass it to handlers through `context.signal`.

## Hooks and tests

Hooks are plain functions. Keep them small and idempotent: a forced shutdown may skip some of the
graceful path. Unit tests can call a handler directly; integration tests should use a real Redis or
Valkey server and `waitUntil` helpers instead of fixed sleeps.
