/* Generated from spec/protocol/v1/welcome.json. Do not edit by hand; run npm run generate:protocol. */

export interface WELCOMETheServerAcceptsARelaySessionSpec54 {
  type: "WELCOME";
  /**
   * The version both sides use from now on.
   */
  protocol_version: number;
  tenant_id: string;
  telemetry_interval_sec: number;
}
