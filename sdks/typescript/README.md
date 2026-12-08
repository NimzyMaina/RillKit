# RillKit for TypeScript / Node.js

Publish and consume Redis and Valkey streams with consumer groups, retries, a dead-letter queue,
ack policies and middleware. This package follows the shared [RillKit specification](../../spec)
so workers in different languages can share streams, groups, DLQs and a control plane.

> **Status: 0.4.3.** Publish, consumer groups, ack policies, retries, DLQ, replay, heartbeats,
> lifecycle, middleware, tracing, schema validation, config files, the direct control plane,
> Relay mode, log capture and trace records are implemented. Coordinated releases share the Python
> SDK's version numbers, and the API may change within the `0.x` series.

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

Integration tests need a throwaway server:

```bash
docker run -d --rm --name rk-redis -p 6390:6379 redis:7
REDIS_URL=redis://localhost:6390/15 npm run test:integration
```

The same suite runs on Valkey and a cluster. The data-plane tests support Redis 6.2+; the tenant
ACL tests need Redis 7+ or Valkey 8 because the ACL rule includes sharded Pub/Sub commands.

```bash
REDIS_URL=redis://localhost:6391/15 npm run test:integration
RILLKIT_TEST_MODE=cluster RILLKIT_TEST_CLUSTER_NODES=127.0.0.1:7101 npm run test:integration
```

Cross-language tests need `uv` and the Python SDK's dev environment:

```bash
RILLKIT_INTEROP=1 REDIS_URL=redis://localhost:6390/15 npm run test:interop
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
