/* Generated from spec/protocol/v1/telemetry_report.json. Do not edit by hand; run npm run generate:protocol. */

export interface TELEMETRY_REPORTWorkerToControlPlaneSpec51 {
  type: "TELEMETRY_REPORT";
  node_id: string;
  /**
   * Unix time in seconds.
   */
  timestamp: number;
  keys: Keys;
  workers: {
    /**
     * Consumer loops running on this node.
     */
    active: number;
    /**
     * Messages being handled right now.
     */
    in_flight: number;
    /**
     * A worker state (spec 2.2). Exact case.
     */
    state: "RUNNING" | "PAUSED" | "MAINTENANCE" | "DRAINING";
    /**
     * XREADGROUP block time in use.
     */
    poll_ms?: number | null;
    batch_size?: number | null;
    /**
     * Process CPU since the last report; null when unknown.
     */
    cpu_pct?: number | null;
    /**
     * Resident memory; null where the platform does not report it.
     */
    mem_mb?: number | null;
  };
  streams: {
    /**
     * Logical stream name.
     */
    stream: string;
    group: string;
    /**
     * Physical key, from the node's key builder.
     */
    stream_key: string;
    /**
     * Physical DLQ key. Never derive it from the stream name.
     */
    dlq_key: string;
    /**
     * XINFO GROUPS lag; null when the server cannot tell.
     */
    lag: number | null;
    pending: number | null;
    /**
     * Messages finished per second since the last report.
     */
    ack_rate_sec: number;
    /**
     * Lanes running for this subscription on this node (added in v1, optional).
     */
    concurrency?: number | null;
    /**
     * This subscription's desired state on this node (added in v1, optional).
     */
    state?: ("RUNNING" | "PAUSED" | "MAINTENANCE" | "DRAINING") | null;
    /**
     * Handler runs that finished and were acknowledged, since the worker started. Optional.
     */
    succeeded_total?: number | null;
    /**
     * Handler runs that raised, nacked or rejected, since the worker started. Optional.
     */
    failed_total?: number | null;
    /**
     * Messages moved to the DLQ, since the worker started. Optional.
     */
    dead_lettered_total?: number | null;
    /**
     * Bytes of the entries handled (each run), since the worker started. Optional.
     */
    bytes_total?: number | null;
    /**
     * Entries in the DLQ now. Optional.
     */
    dlq_length?: number | null;
    /**
     * Handler attempts since the worker started. Optional (added in v1).
     */
    attempts_total?: number | null;
    /**
     * Summed milliseconds from publish to handler start, over those attempts. Optional (added in v1).
     */
    wait_ms_total?: number | null;
    /**
     * Summed milliseconds spent in the handler, over those attempts. Optional (added in v1).
     */
    work_ms_total?: number | null;
  }[];
}
/**
 * The node's key builder (spec 4, 5.1). prefix and tenant are null for plain and custom layouts.
 */
export interface Keys {
  layout: "plain" | "hashtag" | "custom";
  prefix: string | null;
  tenant: string | null;
}
