# Control

```ts
import { Control } from "rillkit";

const control = new Control({
  mode: "valkey",
  nodeId: "worker-1",
  heartbeatInterval: 10,
  refreshInterval: 30,
});
```

| Field | Default | Meaning |
| --- | --- | --- |
| `mode` | `"off"` | `off`, `valkey` or `relay`. |
| `url` | `null` | Relay URL. Required for `relay`. |
| `apiKey` | `null` | Relay bearer token. Required for `relay`. |
| `nodeId` | `<hostname>-<pid>` | This process's node id. |
| `heartbeatInterval` | `10` | Seconds between node heartbeats. |
| `refreshInterval` | `30` | Fallback state refresh, in seconds. |
| `captureLogs` | `false` | Store handler logs in per-message log keys. |
| `inspectMessages` | `false` | Let the control plane read payloads and DLQ errors. |
| `traceRecords` | `false` | Store one metadata record per handler attempt. |
| `insecure` | `false` | Allow `ws://` for a non-loopback Relay. |

`Control.fromEnv()` reads `RILLKIT_CONTROL`, `RILLKIT_CONTROL_URL`, `RILLKIT_API_KEY`,
`RILLKIT_NODE_ID`, `RILLKIT_CAPTURE_LOGS`, `RILLKIT_INSPECT_MESSAGES`,
`RILLKIT_TRACE_RECORDS` and `RILLKIT_CONTROL_INSECURE`.

`mode: "off"` loads no control-plane code and writes no control keys. Relay mode requires the
optional `ws` package.
