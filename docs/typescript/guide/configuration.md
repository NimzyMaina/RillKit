# Configuration

## Environment variables

| Variable | Meaning |
| --- | --- |
| `RILLKIT_URL` / `REDIS_URL` | `redis://` or `rediss://` URL; wins over host/port/db |
| `RILLKIT_HOST`, `RILLKIT_PORT`, `RILLKIT_DB` | Host, port and database when no URL is set |
| `RILLKIT_USERNAME`, `RILLKIT_PASSWORD` | Credentials when the URL has none |
| `RILLKIT_SSL` | `1` / `true` for TLS when connecting by host and port |
| `RILLKIT_MODE` | `standalone` (default) or `cluster` |
| `RILLKIT_CLUSTER_NODES` | Comma-separated `host:port` seed nodes |
| `RILLKIT_KEY_LAYOUT` | `plain` or `hashtag` |
| `RILLKIT_KEY_PREFIX` | Prefix for hash-tagged keys; implies hash-tagged layout |
| `RILLKIT_TENANT` | Tenant id inside hash tags; implies hash-tagged layout |
| `RILLKIT_CONFIG` | Path to a TOML or JSON config file |

`RILLKIT_*` beats the older `REDIS_*` name; code options beat both.

## Config file

A config file is read only when `RILLKIT_CONFIG` (or `config=`) names it. TOML and JSON are
supported; YAML is not implemented yet.

```toml
[connection]
url = "rediss://cache.internal:6379/0"
mode = "cluster"

[keys]
layout = "hashtag"
prefix = "shop"
tenant = "t-42"

[control]
mode = "valkey"
node_id = "worker-1"
```

Secrets are references, never literals: use `password_env`, `password_file`, `api_key_env` or
`api_key_file`. A URL that carries a password must be supplied with `url_env` or `url_file`.
Unknown sections and fields fail at startup.

```toml
[connection]
password_env = "REDIS_PASSWORD"

[control]
api_key_env = "RILLKIT_API_KEY"
```

## Client injection

```ts
import { Broker, Control } from "rillkit";
import { createClient } from "redis";

const client = createClient({ url: "redis://localhost:6379" });
await client.connect();

const broker = new Broker({ client, control: new Control({ mode: "off" }) });
```

For the default configuration, `Broker.fromEnv()` creates the node-redis client for you. The
`client` option is useful for tests or applications that already own a Redis connection.

## Clusters

Use hash-tagged keys by setting a tenant, a key prefix, or `RILLKIT_KEY_LAYOUT=hashtag`. Then a
stream, its DLQ, heartbeat and idempotency markers share one hash slot, so DLQ moves and replay
stay transactions.

```bash
export RILLKIT_MODE=cluster
export RILLKIT_CLUSTER_NODES=127.0.0.1:7000,127.0.0.1:7001
export RILLKIT_TENANT=t-42
```

Cluster mode only supports database 0.
