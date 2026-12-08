"""Small cross-language worker used by tests/interop/interop.test.ts.

Environment:
  MODE=consume|produce
  STREAM, GROUP, CONSUMER
  BODY (JSON for produce)
  FAIL=1 makes the consumer raise and wait for the DLQ entry
  MAX_RETRIES (default 3)
"""
import json
import os
import sys
import threading
import time

from rillkit import Broker, Stream


def value(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


mode = value("MODE", "consume")
stream = Stream(value("STREAM"), group=value("GROUP", "g"))
broker = Broker.from_env()

if mode == "produce":
    entry_id = broker.publish(stream, json.loads(value("BODY", "{}")))
    print(json.dumps({"id": entry_id}), flush=True)
    broker.client.close()
    sys.exit(0)

fail = value("FAIL", "0") == "1"
done = threading.Event()
result = {}


@broker.subscribe(
    stream,
    consumer=value("CONSUMER", "python-worker"),
    max_retries=int(value("MAX_RETRIES", "3")),
    block_ms=50,
    claim_idle_ms=50,
)
def handle(payload, msg):
    result.update({"body": payload, "id": msg.id, "deliveries": msg.deliveries})
    print(json.dumps(result), flush=True)
    done.set()
    if fail:
        raise ValueError("interop fail")


try:
    broker.start()
    if not done.wait(10):
        print("timed out waiting for a message", file=sys.stderr, flush=True)
        sys.exit(2)
    if fail:
        key = broker.keys.dlq(stream)
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and broker.client.xlen(key) == 0:
            time.sleep(0.02)
        if broker.client.xlen(key) == 0:
            print("message did not reach the DLQ", file=sys.stderr, flush=True)
            sys.exit(3)
finally:
    broker.stop(5)
