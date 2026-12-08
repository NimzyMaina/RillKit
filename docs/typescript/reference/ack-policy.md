# AckPolicy

```ts
import { AckPolicy } from "rillkit";

const policy = AckPolicy.NACK_ON_ERROR;
```

| Value | String |
| --- | --- |
| `AckPolicy.NACK_ON_ERROR` | `"nack_on_error"` |
| `AckPolicy.ACK_ALWAYS` | `"ack_always"` |
| `AckPolicy.ACK_FIRST` | `"ack_first"` |
| `AckPolicy.MANUAL` | `"manual"` |

`NACK_ON_ERROR` is the default. `ACK_FIRST` acknowledges before the handler runs. `MANUAL` leaves
every ack and nack to the handler. See [Ack policies](/typescript/guide/ack-policies) for the
matrix.
