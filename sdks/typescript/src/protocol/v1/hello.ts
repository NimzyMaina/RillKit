/* Generated from spec/protocol/v1/hello.json. Do not edit by hand; run npm run generate:protocol. */

export interface HELLOTheWorkerSFirstFrameOnARelayConnectionSpec54 {
  type: "HELLO";
  /**
   * The highest protocol version the worker speaks.
   */
  protocol_version: number;
  node_id: string;
  keys: Keys;
  sdk: {
    language: string;
    version: string;
  };
  /**
   * What the worker lets the control plane see (optional; absent means none).
   */
  capabilities?: {
    inspect_messages?: boolean;
    capture_logs?: boolean;
    /**
     * The worker keeps per-trace records that TRACE_REQUEST can read.
     */
    trace_records?: boolean;
  };
}
/**
 * The node's key builder (spec 4, 5.1). prefix and tenant are null for plain and custom layouts.
 */
export interface Keys {
  layout: "plain" | "hashtag" | "custom";
  prefix: string | null;
  tenant: string | null;
}
