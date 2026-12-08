# Operations

## Who is alive

`activeWorkers()` reads the consumer registry, not `XINFO CONSUMERS`. It includes idle workers
that have not received a message yet.

```ts
const workers = await broker.activeWorkers(orders, "billing");
```

Each lane refreshes a heartbeat key and a sorted-set entry. A clean stop removes both. A crashed
worker disappears when its TTL expires.

## Lag and pending entries

The same information is ordinary Redis data:

```bash
redis-cli XINFO GROUPS orders
redis-cli XPENDING orders billing - + 10
redis-cli XLEN orders-dlq
```

With the control plane enabled, `control.telemetry()` reports lag, pending, ack rate, in-flight
handlers, counters and the physical stream/DLQ keys.

## The DLQ

```ts
await broker.replayDlq(orders, 100);
await broker.replayDlqEntries(orders, ids, { [id]: '{"fixed":true}' });
await broker.purgeDlq(orders);
```

See [Retries and the DLQ](/typescript/guide/retries-and-dlq) for the entry format and transaction
rules.

## Scaling

- Increase `concurrency` to run more lanes in one process.
- Run more processes with the same group to scale across machines.
- Use `idleTimeout` for scale-to-zero workers.
- CPU-bound work belongs in `worker_threads` or separate processes; a CPU-bound handler blocks
  the event loop for every lane in that process.

## Shutdown

Run RillKit under a process manager that sends `SIGTERM`. `broker.run()` finishes the current
message and exits cleanly; give the process manager a grace period longer than your slowest
handler.

## Control plane

Without the control plane, these operations are code or `redis-cli`. With `mode: "valkey"` or
`"relay"`, the same state is visible in the dashboard: nodes, streams, lag, pending, DLQ,
throughput, message logs and traces. See [Control plane](/typescript/guide/control-plane).
