# The dashboard

The dashboard is part of [`rillkit-server`](/typescript/guide/server). It is language-neutral:
every worker reports the same telemetry and applies the same directives, whether it is written in
Python or TypeScript.

From the dashboard you can pause, resume, drain and scale workers, inspect streams and the DLQ,
replay messages, read opt-in per-message logs and follow a trace across streams.

The [shared dashboard tour](/guide/dashboard) covers every screen. To connect this SDK, use
`mode: "relay"` as described in [Control plane](/typescript/guide/control-plane).
