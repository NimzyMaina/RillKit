/** The timing a trace step needs to take its place on the waterfall. */
export interface TimedStep {
  /** Epoch milliseconds when the handler started. */
  started_at: number;
  /** Optional epoch microseconds for `started_at`, when two attempts start in the same millisecond. */
  started_us?: number;
  /** Epoch milliseconds, from the entry id: when the message was published. */
  published_at: number;
  /** 1 for the first attempt, 2 for the retry, and so on. */
  delivery?: number;
}

/**
 * Oldest first, by when the handler started (then by publish time, then by attempt number).
 *
 * The worker orders a trace by span parentage first (see `spec/data-plane.md` section 9.2), which
 * keeps same-millisecond attempts causal but can put a late retry of an early step above the steps
 * that ran before it. The waterfall reads by time instead, so the rows come out as a staircase:
 * oldest at the top, latest at the bottom, each bar where it happens on the shared ruler.
 */
export function orderSteps<T extends TimedStep>(records: readonly T[]): T[] {
  return [...records].sort((a, b) => {
    const started = (r: TimedStep) => r.started_us ?? r.started_at * 1000;
    return (
      started(a) - started(b) ||
      a.published_at - b.published_at ||
      // A retry starts after its first attempt; when timestamps tie, the attempt number settles it.
      (a.delivery ?? 1) - (b.delivery ?? 1)
    );
  });
}

/** A handler attempt with the identity and end time needed to find the attempt before it. */
export interface AttemptTiming extends TimedStep {
  stream: string;
  group: string;
  message_id: string;
  delivery: number;
  finished_at: number;
}

const messageKey = (r: AttemptTiming) =>
  `${r.stream}\u0000${r.group}\u0000${r.message_id}`;

/**
 * Where each attempt's queue wait begins, index-aligned with `records`.
 *
 * A first attempt waits from its publish. A retry waits from the end of the attempt before it:
 * the failed attempt's handler time is not waiting, and it is already drawn on its own row, so
 * counting it again would show the work twice. When the previous attempt's record is missing
 * (expired, or written by a worker that kept none), fall back to the publish: the full message
 * age is the only honest number left.
 */
export function queueWaitStarts<T extends AttemptTiming>(records: readonly T[]): number[] {
  const finished = new Map<string, Map<number, number>>();
  for (const record of records) {
    const key = messageKey(record);
    let attempts = finished.get(key);
    if (!attempts) finished.set(key, (attempts = new Map()));
    attempts.set(record.delivery, record.finished_at);
  }
  return records.map((record) => {
    const prior = finished.get(messageKey(record))?.get(record.delivery - 1);
    return prior === undefined ? record.published_at : Math.max(record.published_at, prior);
  });
}

/** The spans a record needs to be placed under the handler that published its message. */
export interface SpanNode {
  span_id: string;
  parent_span_id: string;
}

/**
 * How many parent hops each record has within the trace, index-aligned with `records`.
 *
 * A record's `parent_span_id` is the publisher's span from the entry's traceparent, so walking the
 * chain gives the causal depth: a step sits under the handler that produced it. A parent that is
 * not one of these records (the external producer, or a worker that kept none) is a root at depth
 * 0. The seen set stops a malformed cycle from looping.
 */
export function parentDepths<T extends SpanNode>(records: readonly T[]): number[] {
  const parents = new Map<string, string>();
  for (const record of records) {
    if (record.span_id) parents.set(record.span_id, record.parent_span_id);
  }
  const spans = new Set(parents.keys());
  return records.map((record) => {
    let span = record.span_id;
    let depth = 0;
    const seen = new Set<string>();
    while (span && parents.has(span) && !seen.has(span)) {
      seen.add(span);
      const parent = parents.get(span) ?? "";
      if (parent === span || !spans.has(parent)) break;
      span = parent;
      depth += 1;
    }
    return depth;
  });
}
