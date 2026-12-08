# Examples

Every example is a small TypeScript program against a real Redis or Valkey server. Install with
`npm install rillkit` and point `RILLKIT_URL` at your server.

Most scripts use short `blockMs` and `claimIdleMs` values so retries and idle behaviour are visible
in seconds. In a real service use `broker.run()` and the defaults.

- [Basic worker](/typescript/examples/basic-worker)
- [Two-stage pipeline](/typescript/examples/pipeline)
- [Retries and the DLQ](/typescript/examples/retries-and-dlq)
- [Reject vs nack](/typescript/examples/reject-vs-nack)
- [Manual ack](/typescript/examples/manual-ack)
- [Timing and idempotency middleware](/typescript/examples/middleware-timing-and-idempotency)
- [Multiple workers](/typescript/examples/multiple-workers)
- [Schema validation](/typescript/examples/schema-models)
- [Express publisher](/typescript/examples/express-publisher)
- [Migrating from raw node-redis](/typescript/examples/migrating-from-raw-node-redis)
- [Graceful shutdown](/typescript/examples/graceful-shutdown)
