import { describe, expect, it } from "vitest";

import {
  deadLetterEntry,
  idleExpired,
  idleReadBlockMs,
  laneConsumerName,
  queueWaitMs,
  replayEntry,
  retriesExhausted,
  retryWaitMs,
} from "../../src/consumer.js";
import {
  array,
  boolean,
  caseId,
  number,
  object,
  readVector,
  string,
  stringRecord,
} from "../helpers/spec.js";

const DATA_PLANE = readVector("data_plane.json");

function group(name: string): Record<string, unknown>[] {
  return array(DATA_PLANE[name], name).map((item, index) =>
    object(item, `data_plane.${name}[${index}]`),
  );
}

function nullableNumber(value: unknown, name: string): number | null {
  return value === null ? null : number(value, name);
}

describe("spec/conformance/data_plane.json retry_wait", () => {
  for (const [index, testCase] of group("retry_wait").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      const got = retryWaitMs(
        number(testCase.claim_idle_ms, "claim_idle_ms"),
        number(testCase.backoff, "backoff"),
        number(testCase.max_backoff_ms, "max_backoff_ms"),
        number(testCase.times_delivered, "times_delivered"),
      );
      expect(got).toBeCloseTo(number(testCase.expect_ms, "expect_ms"), 6);
    });
  }
});

describe("spec/conformance/data_plane.json retries_exhausted", () => {
  for (const [index, testCase] of group("retries_exhausted").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      expect(
        retriesExhausted(
          nullableNumber(testCase.max_retries, "max_retries"),
          number(testCase.deliveries, "deliveries"),
        ),
      ).toBe(boolean(testCase.expect, "expect"));
    });
  }
});

describe("spec/conformance/data_plane.json dead_letter", () => {
  for (const [index, testCase] of group("dead_letter").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      const got = deadLetterEntry(
        stringRecord(testCase.fields, "fields"),
        string(testCase.msg_id, "msg_id"),
        string(testCase.stream, "stream"),
        string(testCase.group, "group"),
        string(testCase.error, "error"),
        number(testCase.deliveries, "deliveries"),
      );
      expect(got).toEqual(stringRecord(testCase.expect, "expect"));
    });
  }
});

describe("spec/conformance/data_plane.json replay", () => {
  for (const [index, testCase] of group("replay").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      expect(replayEntry(stringRecord(testCase.fields, "fields"))).toEqual(
        stringRecord(testCase.expect, "expect"),
      );
    });
  }
});

describe("spec/conformance/data_plane.json lane_consumer", () => {
  for (const [index, testCase] of group("lane_consumer").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      expect(
        laneConsumerName(string(testCase.consumer, "consumer"), number(testCase.index, "index")),
      ).toBe(string(testCase.expect, "expect"));
    });
  }
});

describe("spec/conformance/data_plane.json queue_wait", () => {
  for (const [index, testCase] of group("queue_wait").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      expect(
        queueWaitMs(
          number(testCase.published_ms, "published_ms"),
          number(testCase.started_ms, "started_ms"),
        ),
      ).toBeCloseTo(number(testCase.expect_ms, "expect_ms"), 6);
    });
  }
});

describe("spec/conformance/data_plane.json idle_expired", () => {
  for (const [index, testCase] of group("idle_expired").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      expect(
        idleExpired(
          nullableNumber(testCase.remaining_s, "remaining_s"),
          number(testCase.in_flight, "in_flight"),
        ),
      ).toBe(boolean(testCase.expect, "expect"));
    });
  }
});

describe("spec/conformance/data_plane.json idle_block", () => {
  for (const [index, testCase] of group("idle_block").entries()) {
    it(`${index}: ${caseId(testCase)}`, () => {
      expect(
        idleReadBlockMs(
          number(testCase.remaining_s, "remaining_s"),
          number(testCase.block_ms, "block_ms"),
          number(testCase.idle_timeout_s, "idle_timeout_s"),
        ),
      ).toBe(number(testCase.expect_ms, "expect_ms"));
    });
  }
});
