/* Generated from spec/protocol/v1/error.json. Do not edit by hand; run npm run generate:protocol. */

/**
 * Sent just before the server closes the connection with the matching close code.
 */
export interface ERRORTheServerRefusesOrEndsARelaySessionSpec54 {
  type: "ERROR";
  /**
   * UNAUTHORIZED (close 4001): missing, unknown or revoked API key. TENANT_MISMATCH (4003): the HELLO keys do not match the key's tenant. UNSUPPORTED_VERSION (4006). BAD_FRAME (4400): a frame was not valid. REPLACED (4009): the same node id connected again.
   */
  code: "UNAUTHORIZED" | "TENANT_MISMATCH" | "UNSUPPORTED_VERSION" | "BAD_FRAME" | "REPLACED";
  message: string;
}
