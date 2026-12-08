# Keys

Your code uses logical names such as `Stream("orders")`. The broker's key builder,
`broker.keys`, turns a stream into every physical key RillKit reads and writes. Never build a key
by hand.

## PlainKeys

The default outside a cluster. It preserves the names used by the earliest SDKs.

| Purpose | Key |
| --- | --- |
| Stream | `orders` |
| DLQ | `orders-dlq` (or the custom `dlq` name) |
| Heartbeat | `rillkit:workers:orders:billing:<consumer>` |
| Idempotency | `rillkit:done:orders:<key>` |
| Consumer registry | `rillkit:consumers:orders:billing` |
| Logs | `rillkit:logs:orders:<message id>` |

## HashTagKeys

The default on a cluster. Everything for a stream shares a hash slot.

```ts
const keys = new HashTagKeys({ prefix: "shop", tenant: "t-42" });

keys.stream(orders); // shop:{t-42:orders}:stream
keys.dlq(orders);    // shop:{t-42:orders}:dlq
keys.consumers(orders, "billing"); // shop:{t-42:orders}:consumers:billing
keys.stateGlobal();  // shop:{t-42:}:state:global
```

`prefix` defaults to `rk`. A tenant is for naming and placement only, not access control: take it
from trusted server-side configuration, never from a message.

## Custom builders

Extend `KeyBuilder` and override what you need. The base class provides working defaults for the
control keys; a custom layout reports `{ layout: "custom", prefix: null, tenant: null }` unless
overridden.

The stream and DLQ should share a slot if you want an atomic DLQ move. Heartbeat keys for one
stream and group should share the prefix returned by `heartbeatPrefix`.

## Control keys

Control-plane keys live under the control tag:

```text
rillkit:state:global
rillkit:state:stream:orders:billing
rillkit:state:node:worker-1
rillkit:dedup:<directive id>
rillkit:nodes
rillkit:nodes:<node id>
rillkit:ctl:broadcast
rillkit:ctl:node:<node id>
rillkit:trace:<trace id>
```

No code lists keys with `SCAN`; registries and the key builder provide everything.
