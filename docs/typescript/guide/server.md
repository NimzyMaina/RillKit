# Running the server

`rillkit-server` is the optional control plane, autoscaler and dashboard. It is the same server for
every SDK: it does not import TypeScript code and it does not need a TypeScript runtime.

Run it with the published image or the demo:

```bash
curl -fsSLO https://raw.githubusercontent.com/NimzyMaina/RillKit/main/deploy/demo.yaml
docker compose -f demo.yaml up -d
```

Then connect a TypeScript worker with `relay` mode:

```ts
import { Broker, Control } from "rillkit";

const broker = new Broker({
  control: new Control({
    mode: "relay",
    url: "wss://your-server.example.com",
    apiKey: process.env.RILLKIT_API_KEY,
  }),
});
```

See the shared [server guide](/guide/server) for deployment, Postgres, TLS and autoscaling. The
worker-side behaviour is in [Control plane](/typescript/guide/control-plane).
