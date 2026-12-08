# Settings

```ts
import { Settings } from "rillkit";

const settings = new Settings({
  url: "redis://localhost:6379/0",
  mode: "standalone",
});
```

| Field | Meaning |
| --- | --- |
| `url` | `redis://` or `rediss://` URL. |
| `host`, `port`, `db` | Used when no URL is set. |
| `username`, `password` | Credentials when the URL has none. |
| `ssl` | TLS when connecting by host and port. |
| `backend` | `redis` or `valkey`; both use node-redis. |
| `mode` | `standalone` or `cluster`. |
| `clusterNodes` | Seed `host:port` nodes. |
| `keyLayout` | `plain` or `hashtag`. |
| `keyPrefix`, `tenant` | Imply hash-tagged keys. |

`Settings.fromEnv()` reads `RILLKIT_*` over legacy `REDIS_*`, then a named config file.
`settings.client()` builds the node-redis client; `settings.keyBuilder()` picks the layout.
`settings.toJSON()` and `String(settings)` redact passwords and URL credentials.
