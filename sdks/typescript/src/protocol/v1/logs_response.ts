/* Generated from spec/protocol/v1/logs_response.json. Do not edit by hand; run npm run generate:protocol. */

export interface LOGS_RESPONSEAWorkerSAnswerToLOGS_REQUESTSpec54 {
  type: "LOGS_RESPONSE";
  request_id: string;
  /**
   * Oldest first; empty when nothing was captured (capture_logs off, or expired).
   *
   * @maxItems 1000
   */
  records: {
    [k: string]: string;
  }[];
  error?: string;
}
