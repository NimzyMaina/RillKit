/* Generated from spec/protocol/v1/messages_request.json. Do not edit by hand; run npm run generate:protocol. */

export interface MESSAGES_REQUESTTheServerAsksAWorkerForAPageOfAStreamSOrDLQSEntriesSpec54 {
  type: "MESSAGES_REQUEST";
  request_id: string;
  stream: string;
  group: string;
  source?: "stream" | "dlq";
  count?: number;
  /**
   * Return entries older than this id (exclusive): the next page.
   */
  before?: string;
  /**
   * Return exactly these entries instead of a page.
   *
   * @maxItems 200
   */
  ids?: string[];
  /**
   * Return only entries newer than this id (exclusive): the oldest count of them, newest first. Not with before.
   */
  after?: string;
}
