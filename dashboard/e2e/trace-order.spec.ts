import { expect, test } from "@playwright/test";
import { orderSteps, parentDepths, queueWaitStarts } from "../src/lib/trace-order";

// The waterfall reads oldest first by start time, not by the worker's causal order
// (spec/data-plane.md section 9.2). These run in Node; no browser is needed.

const step = (
  name: string,
  started_at: number,
  published_at: number,
  delivery = 1,
  started_us?: number,
) => ({
  name,
  started_at,
  published_at,
  delivery,
  started_us,
});

test("steps are oldest first, ties by publish time", () => {
  const records = [step("retry", 300, 10), step("first", 20, 0), step("second", 120, 60)];
  expect(orderSteps(records).map((r) => r.name)).toEqual(["first", "second", "retry"]);
});

test("a retry follows its first attempt when the timestamps tie", () => {
  const first = step("try 1", 10, 5, 1, 10_000_000);
  const retry = step("try 2", 10, 5, 2, 10_000_000);
  expect(orderSteps([retry, first]).map((r) => r.name)).toEqual(["try 1", "try 2"]);
});

test("attempts in the same millisecond order by started_us", () => {
  const slow = step("slow", 10, 5, 1, 10_000_900);
  const quick = step("quick", 10, 5, 1, 10_000_100);
  expect(orderSteps([slow, quick]).map((r) => r.name)).toEqual(["quick", "slow"]);
});

test("the records passed in are not reordered", () => {
  const records = [step("b", 2, 0), step("a", 1, 0)];
  orderSteps(records);
  expect(records.map((r) => r.name)).toEqual(["b", "a"]);
});

const attempt = (
  message_id: string,
  delivery: number,
  published_at: number,
  started_at: number,
  finished_at: number,
) => ({
  stream: "orders",
  group: "billing",
  message_id,
  delivery,
  published_at,
  started_at,
  finished_at,
});

test("a first attempt waits from its publish", () => {
  expect(queueWaitStarts([attempt("m-1", 1, 10, 50, 70)])).toEqual([10]);
});

test("a retry waits from the end of the attempt before it", () => {
  const first = attempt("m-2", 1, 10, 20, 90);
  const retry = attempt("m-2", 2, 10, 200, 260);
  expect(queueWaitStarts([first, retry])).toEqual([10, 90]);
});

test("a retry without its previous record waits from its publish", () => {
  expect(queueWaitStarts([attempt("m-3", 2, 10, 200, 260)])).toEqual([10]);
});

test("attempts of different messages keep their own wait", () => {
  const first = attempt("m-4", 1, 10, 20, 90);
  const other = attempt("m-5", 1, 15, 30, 40);
  expect(queueWaitStarts([first, other])).toEqual([10, 15]);
});

const span = (span_id: string, parent_span_id: string) => ({ span_id, parent_span_id });

test("parent depth follows the spans present in the trace", () => {
  expect(
    parentDepths([
      span("a", "caller"),
      span("b", "a"),
      span("c", "b"),
      span("d", "caller"),
    ]),
  ).toEqual([0, 1, 2, 0]);
});

test("a parent outside the trace makes a root", () => {
  expect(parentDepths([span("a", "external")])).toEqual([0]);
});

test("a malformed span cycle stops instead of looping", () => {
  expect(parentDepths([span("a", "b"), span("b", "a")])).toEqual([2, 2]);
});
