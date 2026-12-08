# Concepts

RillKit is a thin layer over [Redis Streams](https://redis.io/docs/latest/develop/data-types/streams/).
The names are the same in every SDK.

| Term | Meaning |
| --- | --- |
| Stream | An append-only log. `Stream("orders")` names one. |
| Entry | One message: an id like `1794669071538-1`, a `data` field and optional headers. |
| Group | A cursor over a stream. Consumers in one group share the work. |
| Consumer | A named reader inside a group. Each RillKit lane has its own name. |
| Pending | An entry delivered to a consumer and not yet acknowledged. |
| DLQ | A second stream holding entries that ran out of retries or were rejected. |
| Lane | One asynchronous consumer loop. `concurrency` controls how many run. |

## The wire format

Every message is an ordinary stream entry. The body is JSON in a field called `data`; headers are
extra fields next to it.

```text
XADD orders * data '{"id":1,"total":42.5}' traceparent 00-...
```

That means anything that can call `XADD` can publish to RillKit, and anything that can call
`XREADGROUP` can consume from it. The [specification](https://github.com/NimzyMaina/RillKit/tree/main/spec)
defines the exact field names, retry rules and keys.

## At-least-once

A message is acknowledged after the handler returns successfully. If a process dies after the
handler ran but before the `XACK`, the message is delivered again. Use
[`Idempotent`](/typescript/guide/middleware) or a business-level idempotency key when that matters.

## What a worker does

1. Create the consumer group if it does not exist.
2. Claim pending entries that have been idle long enough.
3. Read new entries with `XREADGROUP`.
4. Run the handler, then ack, nack or dead-letter the entry.
5. Refresh a heartbeat and keep the consumer registry current.

The library owns this loop. Your handler owns the work.

## Where next

- [Getting started](/typescript/guide/getting-started)
- [Publishing](/typescript/guide/publishing) and [Consuming](/typescript/guide/consuming)
- [Retries and the DLQ](/typescript/guide/retries-and-dlq)
