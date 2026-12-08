# Key builders

```ts
import { HashTagKeys, PlainKeys } from "rillkit";

const plain = new PlainKeys();
const tagged = new HashTagKeys({ prefix: "shop", tenant: "t-42" });
```

`KeyBuilder` is the abstract base. Override `stream`, `dlq` and `heartbeatPrefix` for a custom
layout; the control-key defaults are provided.

| Builder | Layout |
| --- | --- |
| `PlainKeys` | `orders`, `orders-dlq`, `rillkit:workers:...` |
| `HashTagKeys` | `shop:{t-42:orders}:stream`, `...:dlq`, `...:workers:...` |

`HashTagKeys` is the default on a cluster. A tenant or prefix implies it on a single server too.
`keySlot(key)` returns the Redis Cluster slot; `describe()` returns the descriptor sent to the
control plane.

See [Keys](/typescript/guide/keys) for the full table and naming rules.
