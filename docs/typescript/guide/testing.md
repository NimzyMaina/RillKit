# Testing

## Unit-test handlers

Keep the work in a plain async function when you can:

```ts
export async function handleOrder(order: Order) {
  return charge(order);
}

broker.subscribe(orders, (order) => handleOrder(order));
```

Then test `handleOrder` directly, with no Redis. For code that needs the context, extract the
logic and pass a small fake. Reserve `Message`/`Broker` fakes for middleware tests.

## Integration tests

Use a real Redis or Valkey server, unique stream names and a polling helper:

```ts
async function waitUntil(predicate: () => boolean | Promise<boolean>, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() >= deadline) throw new Error("condition not met");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}
```

Start a test broker with `blockMs: 50` and `claimIdleMs: 50` so retries finish quickly, and always
stop it in `finally`. Delete the stream, DLQ, registry and idempotency keys with a separate admin
client.

Do not sleep to wait for an event. Use `waitUntil`; use a short settle only to prove that an
event does **not** happen. Use unique names when tests can run in parallel, and never flush a
cluster.

## Conformance

The shared vectors under
[`spec/conformance`](https://github.com/NimzyMaina/RillKit/tree/main/spec/conformance) are the
contract with the other SDKs. Run them with `npm run test:conformance`. They need no server.

## The test matrix

The CI suite runs the data plane on Node 22, 24 and 26, Redis 7 and Valkey 8, standalone and
cluster, plus the Python interoperability suite. Tests that need Redis are skipped locally unless
`REDIS_URL` is set.
