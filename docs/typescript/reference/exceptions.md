# Exceptions

```ts
import {
  AckMessage,
  ConfigurationError,
  DecodeError,
  NackMessage,
  PublishError,
  RejectMessage,
  RillkitError,
} from "rillkit";
```

| Class | Meaning |
| --- | --- |
| `RillkitError` | Base class. |
| `ConfigurationError` | Invalid settings, keys or control configuration. |
| `PublishError` | The body could not be encoded or written. |
| `DecodeError` | The body is missing or invalid. Dead-lettered, never retried. |
| `AckMessage` | Handler control flow: acknowledge and stop. |
| `NackMessage` | Handler control flow: retry. |
| `RejectMessage` | Handler control flow: dead-letter the entry now. |

`AckMessage`, `NackMessage` and `RejectMessage` are control flow, not failures. The text of a
`RejectMessage` becomes the DLQ `x-error` (or `rejected` when empty).
