# Performance

RillKit adds a thin async layer around Redis Streams. Throughput is usually limited by your
handler, the Redis round trips, or the number of lanes, not by the SDK.

## Things that matter

- **Lanes**. Each lane is one async loop with one blocking connection. Raise `concurrency` until
  the handler or Redis is saturated.
- **Batch size**. A larger `count` reduces `XREADGROUP` round trips but increases per-lane work.
- **Block time**. `blockMs` trades wake-up latency against idle polling. The default 5 seconds is
  fine for long-running workers; use 50–200 ms in tests.
- **Event loop**. A CPU-bound handler blocks every lane in the process. Use `worker_threads` or
  multiple processes for CPU-heavy work.
- **Connections**. Blocking reads need a duplicated client per lane. On a cluster a duplicate
  connects to every node, so budget `lanes × nodes` connections.
- **Acknowledgements**. The default ack policy adds an `XACK` per successful message. Use
  `ACK_FIRST` only when at-most-once is acceptable.

## Measuring

Use Redis `XINFO GROUPS` for lag/pending, the control-plane telemetry for per-stream counters and
ack rate, and your own metrics around the handler. Do not infer handler speed from Redis latency:
they measure different things.

The Python [performance page](/guide/performance) describes the reference load tests; the TS SDK
targets the same protocol and connection patterns.
