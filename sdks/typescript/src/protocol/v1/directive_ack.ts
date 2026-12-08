/* Generated from spec/protocol/v1/directive_ack.json. Do not edit by hand; run npm run generate:protocol. */

export type DIRECTIVE_ACKWorkerToControlPlaneSpec53 = {
  type: "DIRECTIVE_ACK";
  /**
   * null only when a REJECTED directive had no usable id.
   */
  directive_id: string | null;
  node_id: string;
  /**
   * APPLIED: stored and announced. DUPLICATE: already applied within 60 s. REJECTED: malformed, nothing written. FAILED: an error while applying.
   */
  status: "APPLIED" | "DUPLICATE" | "REJECTED" | "FAILED";
  /**
   * This node's view after the directive, for the targeted subscription if it runs here.
   */
  current_state: {
    concurrency: number;
    /**
     * A worker state (spec 2.2). Exact case.
     */
    state: "RUNNING" | "PAUSED" | "MAINTENANCE" | "DRAINING";
  };
  error?: string;
  /**
   * Action directives only (EXECUTE_REPLAY, DELETE_DLQ, CREATE_STREAM).
   */
  result?: {
    replayed?: number;
    set_id?: string;
    missing?: string[];
    deleted?: number;
    created?: boolean;
  };
};
