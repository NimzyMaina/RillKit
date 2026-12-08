/* Generated from spec/protocol/v1/directive.json. Do not edit by hand; run npm run generate:protocol. */

/**
 * Structure only. The rules that need more than a schema (both stream and group or neither, set_id or count) are in spec/conformance/directives.json.
 */
export type DIRECTIVEControlPlaneToWorkerSpec52 = {
  type: "DIRECTIVE";
  /**
   * Unique per directive; a repeat within 60 s is a duplicate.
   */
  directive_id: string;
  cmd:
    | "SET_STATE"
    | "SET_CONCURRENCY"
    | "SET_POLL_CONFIG"
    | "MAINTENANCE_ON"
    | "MAINTENANCE_OFF"
    | "EXECUTE_REPLAY"
    | "DELETE_DLQ"
    | "CREATE_STREAM";
  scope?: "global" | "stream" | "node";
  target?: {
    node_id?: string;
    stream?: string;
    group?: string;
  };
  params?: {
    /**
     * A worker state (spec 2.2). Exact case.
     */
    state?: "RUNNING" | "PAUSED" | "MAINTENANCE" | "DRAINING";
    concurrency?: number;
    block_ms?: number;
    /**
     * Alias of block_ms; block_ms wins when both are set.
     */
    poll_ms?: number;
    batch_size?: number;
    count?: number;
    set_id?: string;
    /**
     * DLQ entry ids (EXECUTE_REPLAY, DELETE_DLQ).
     *
     * @minItems 1
     * @maxItems 1000
     */
    ids?: [string, ...string[]];
    /**
     * EXECUTE_REPLAY with ids: new data field values by entry id.
     */
    data?: {
      [k: string]: string;
    };
    /**
     * DELETE_DLQ: the whole DLQ.
     */
    all?: true;
    /**
     * CREATE_STREAM: where the group starts.
     */
    start?: "$" | "0";
  };
  /**
   * Free text for audit logs, e.g. AUTOSCALE_LAG_THRESHOLD_EXCEEDED.
   */
  reason?: string;
};
