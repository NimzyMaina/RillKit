# Control plane

The control plane is optional. With `mode: "off"` (the default) RillKit is the plain library:
no control keys, no listener and no Relay connection.

## Direct (`valkey`) mode

`valkey` reads desired state from the Redis/Valkey keys and listens on the control channels. A
server with direct access can write those keys.

```ts
import { Broker, Control } from "rillkit";

const broker = new Broker({
  control: new Control({
    mode: "valkey",
    nodeId: "worker-1",
    heartbeatInterval: 10,
    refreshInterval: 30,
    captureLogs: false,
    traceRecords: false,
  }),
});
```

A directive can be applied through the client itself or by another client with access:

```ts
const control = broker.control;
if (control) {
  const ack = await control.apply({
    directive_id: "pause-1",
    cmd: "SET_STATE",
    scope: "global",
    params: { state: "PAUSED" },
  });
  console.log(ack.status); // APPLIED
}
```

Supported directives include `SET_STATE`, `SET_CONCURRENCY`, `SET_POLL_CONFIG`,
`MAINTENANCE_ON`/`OFF`, `EXECUTE_REPLAY`, `DELETE_DLQ` and `CREATE_STREAM`. Directive ids are
deduplicated for 60 seconds.

## Relay mode

`relay` adds the outbound connection to `rillkit-server`: telemetry and acknowledgements go up,
directives, log requests and message-browse requests come down. Workers keep consuming under the
last stored state if the Relay is unavailable.

```ts
const broker = new Broker({
  control: new Control({
    mode: "relay",
    url: "wss://cloud.example.com",
    apiKey: process.env.RILLKIT_API_KEY,
    nodeId: "worker-1",
  }),
});
```

Relay mode needs the optional `ws` package (`npm install ws`). The worker connects to
`<url>/relay/v1` with `Authorization: Bearer <api key>`.

## Environment

```bash
export RILLKIT_CONTROL=valkey        # or relay / off
export RILLKIT_NODE_ID=worker-1
export RILLKIT_CONTROL_URL=wss://cloud.example.com
export RILLKIT_API_KEY=...
export RILLKIT_CAPTURE_LOGS=0
export RILLKIT_TRACE_RECORDS=0
```

`Control.captureLogs` stores handler logs written through the context logger. It is off by default
because logs often contain payloads. `Control.traceRecords` stores metadata-only attempt records
in the trace key for one hour.

## Tenant isolation

On a shared cluster, use a tenant and a per-tenant ACL user as described in
[the keyspace specification](https://github.com/NimzyMaina/RillKit/blob/main/spec/control-plane.md).
The SDK never lists keys with `SCAN`; consumers and nodes are found through their registries.
