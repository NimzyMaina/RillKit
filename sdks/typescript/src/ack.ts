/** What happens to a message when its handler finishes. */
export const AckPolicy = {
  /** Ack when the handler returns, nack when it raises. The default. */
  NACK_ON_ERROR: "nack_on_error",
  /** Ack when the handler returns or raises. Failures are logged and dropped. */
  ACK_ALWAYS: "ack_always",
  /** Ack before the handler runs. At-most-once: a crash loses the message. */
  ACK_FIRST: "ack_first",
  /** rillkit never acks; the handler must call `message.ack()`. */
  MANUAL: "manual",
} as const;

export type AckPolicy = (typeof AckPolicy)[keyof typeof AckPolicy];
