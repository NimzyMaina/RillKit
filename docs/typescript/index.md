# RillKit for TypeScript and Node.js

Publish and consume Redis and Valkey streams with consumer groups, retries, a dead-letter queue,
ack policies and middleware. The package follows the same [specification](https://github.com/NimzyMaina/RillKit/tree/main/spec) as the Python
SDK, so workers in different languages can share streams, groups, DLQs and a control plane.

```bash
npm install rillkit
```

RillKit for TypeScript is ESM-only and needs **Node.js 22 or newer**. Redis 6.2+ works for the
data plane; the tenant ACL and control-plane features need Redis 7+ or Valkey 8.

The package is currently a pre-release. Start with [Getting started](/typescript/guide/getting-started),
then read [Configuration](/typescript/guide/configuration) and [Control plane](/typescript/guide/control-plane).

## What it provides

- JSON stream entries with a pluggable codec and optional [Standard Schema](https://standardschema.dev/)
  body validation.
- Consumer groups, concurrent lanes, heartbeats and `activeWorkers()`.
- Retries with backoff, a DLQ, replay with replacement data, and all four ack policies.
- Middleware, `Idempotent`, W3C `traceparent` propagation and optional log/trace capture.
- Standalone or cluster Redis/Valkey, plus the `valkey` and `relay` control-plane modes.
