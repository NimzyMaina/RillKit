# RillKit for TypeScript / Node.js

Publish and consume Redis and Valkey streams with consumer groups, retries, a dead-letter queue,
ack policies and middleware. This package follows the shared [RillKit specification](../../spec)
so workers in different languages can share streams, groups, DLQs and a control plane.

> **Status: Phase 0 scaffold.** The data plane and control plane are being ported from
> [`sdks/python`](../python). The package is not published yet and the API may change before
> `0.1.0`.

## Requirements

- Node.js 22 or newer
- Redis 7 or newer, or Valkey 8 or newer
- TypeScript 5.9 or newer for the type definitions (optional)

## Development

The tests read the shared conformance vectors from `spec/` at the repository root.

```bash
cd sdks/typescript
npm ci
npm run typecheck
npm run lint
npm run test:unit
npm run test:conformance
npm run build
```

Live client checks need a throwaway server:

```bash
docker run -d --rm --name rk-redis -p 6390:6379 redis:7
REDIS_URL=redis://localhost:6390/0 npm run spike:client

../../scripts/test-cluster.sh redis 7101
REDIS_CLUSTER_NODES=127.0.0.1:7101 npm run spike:cluster
../../scripts/test-cluster.sh stop redis
```

Redis/Valkey integration tests arrive with the consumer in Phase 1. The cluster tests use
`scripts/test-cluster.sh` from the repository root, as the Python SDK does.

## License

Apache License 2.0. See `LICENSE` and `NOTICE`.
