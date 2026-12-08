/* Generated from spec/protocol/v1/trace_response.json. Do not edit by hand; run npm run generate:protocol. */

export interface TRACE_RESPONSEAWorkerSAnswerToTRACE_REQUESTSpec54 {
  type: "TRACE_RESPONSE";
  request_id: string;
  trace_id: string;
  /**
   * Oldest first; empty when the worker keeps no trace records or the key expired. Metadata only: never payloads or exception text.
   *
   * @maxItems 1000
   */
  records: {
    trace_id: string;
    /**
     * The handler attempt's span id.
     */
    span_id: string;
    /**
     * The span id in the entry's traceparent, i.e. the publisher's span.
     */
    parent_span_id: string;
    stream: string;
    group: string;
    message_id: string;
    consumer: string;
    node_id: string;
    /**
     * Delivery number of this attempt (1 for the first).
     */
    delivery: number;
    /**
     * When the entry was added, in epoch milliseconds (from the entry id).
     */
    published_at: number;
    started_at: number;
    /**
     * Optional epoch microseconds for started_at; orders attempts that start in the same millisecond.
     */
    started_us?: number;
    finished_at: number;
    outcome: "ok" | "error" | "dead_letter";
  }[];
  error?: string;
}
