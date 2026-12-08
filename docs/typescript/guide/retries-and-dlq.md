# Retries and the DLQ

`maxRetries` counts retries after the first attempt. With the default `3`, a handler can run at
most four times for one entry. `null` means unlimited.

## When a message is retried

After a nack, the entry stays in the consumer's pending list. A claim pass takes it back once it
has been idle for:

```text
min(claimIdleMs * backoff ^ (timesDelivered - 1), maxBackoffMs)
```

The default is a constant 60 seconds (`claimIdleMs: 60_000`, `backoff: 1`). A flaky upstream can
use `backoff: 2` and a cap.

Claiming works on Redis 6.2 and newer. On Redis 7+ a trimmed pending entry is removed by
`XCLAIM`; on 6.2 RillKit reconciles with `XRANGE` and acks it. A trimmed entry never reaches the
handler.

## The DLQ

A message is dead-lettered when:

- the handler raises and `retriesExhausted(maxRetries, deliveries)` is true;
- the handler calls `reject()` or throws `RejectMessage`;
- the body or schema cannot be decoded;
- the handler `nack()`s and no retries remain.

The DLQ key comes from the key builder. Each entry keeps its original fields and adds:

| Field | Value |
| --- | --- |
| `x-original-id` | The original entry id. |
| `x-stream` | The logical stream name. |
| `x-group` | The consumer group. |
| `x-error` | The reason, cut to 1000 Unicode code points. |
| `x-deliveries` | The delivery count. |

## Replay

```ts
const moved = await broker.replayDlq(orders, 100);
const [count, missing] = await broker.replayDlqEntries(orders, ids, {
  [id]: '{"fixed":true}',
});
await broker.deleteDlqEntries(orders, ids);
const removed = await broker.purgeDlq(orders);
```

Replay adds the entry to the stream and deletes it from the DLQ, in one transaction when both
keys share a hash slot. Before the transaction RillKit checks that the destination is absent or a
stream; a key of another type raises `ConfigurationError` and the DLQ entry stays in place, since
Redis would otherwise run the `XDEL` even when the `XADD` fails. Replay drops every `x-` field and
keeps the body, traceparent and other headers. `data` can replace the payload before it is handled
again.

If the keys are in different slots, the add happens first and the delete after: a failure can
replay an entry twice but never loses it.
