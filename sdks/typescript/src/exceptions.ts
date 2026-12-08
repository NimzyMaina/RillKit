/** Errors raised by rillkit, and control-flow errors handlers can throw. */
export class RillkitError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

/** The connection or key settings are invalid or contradictory. */
export class ConfigurationError extends RillkitError {}

/** The message could not be encoded or written to the stream. */
export class PublishError extends RillkitError {}

/** The body could not be decoded or validated. Never retried; goes straight to the DLQ. */
export class DecodeError extends RillkitError {}

/** Throw from a handler to stop processing and acknowledge the message. */
export class AckMessage extends RillkitError {}

/** Throw from a handler to stop processing and leave the message pending for a retry. */
export class NackMessage extends RillkitError {}

/** Throw from a handler to send the message to the DLQ without retrying it. */
export class RejectMessage extends RillkitError {}
