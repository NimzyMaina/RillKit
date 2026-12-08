/* Generated from spec/protocol/v1/logs_request.json. Do not edit by hand; run npm run generate:protocol. */

export interface LOGS_REQUESTTheServerAsksAWorkerForOneMessageSCapturedLogsSpec54 {
  type: "LOGS_REQUEST";
  request_id: string;
  /**
   * Logical stream name.
   */
  stream: string;
  msg_id: string;
}
