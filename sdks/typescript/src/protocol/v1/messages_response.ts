/* Generated from spec/protocol/v1/messages_response.json. Do not edit by hand; run npm run generate:protocol. */

export interface MESSAGES_RESPONSEAWorkerSAnswerToMESSAGES_REQUESTSpec54 {
  type: "MESSAGES_RESPONSE";
  request_id: string;
  /**
   * Newest first.
   *
   * @maxItems 200
   */
  messages: {
    id: string;
    size: number;
    /**
     * The entry without x- fields; null unless the worker allows inspect_messages.
     */
    fields: {
      [k: string]: string;
    } | null;
    traceparent: string | null;
    status?: "waiting" | "pending" | "acked";
    deliveries?: number | null;
    consumer?: string | null;
    idle_ms?: number | null;
    dead_letter?: {
      original_id: string | null;
      stream: string | null;
      group: string | null;
      deliveries: number;
      /**
       * null unless the worker allows inspect_messages.
       */
      error: string | null;
    };
  }[];
  next_before: string | null;
  total: number;
  /**
   * Whether fields and errors are included (inspect_messages).
   */
  payloads: boolean;
  error?: string;
  /**
   * With after: more new entries than count arrived.
   */
  more_after: boolean;
  /**
   * When the worker read the page, ISO 8601.
   */
  as_of?: string;
}
