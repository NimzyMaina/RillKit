/* Generated from spec/protocol/v1/trace_request.json. Do not edit by hand; run npm run generate:protocol. */

export interface TRACE_REQUESTTheServerAsksAWorkerForOneTraceSRecordsSpec54 {
  type: "TRACE_REQUEST";
  request_id: string;
  /**
   * W3C trace id (32 lowercase hex digits).
   */
  trace_id: string;
}
