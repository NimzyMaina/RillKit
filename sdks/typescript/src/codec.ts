import { DecodeError, PublishError } from "./exceptions.js";

/** Encodes a body into the `data` field of a stream entry, and decodes it back. */
export interface Codec<T> {
  encode(body: T): string;
  decode(raw: string): T;
}

/**
 * A synchronous or asynchronous validator compatible with Standard Schema v1 (Zod, Valibot,
 * ArkType and others). The core does not depend on any of them.
 */
export interface Schema<T> {
  readonly "~standard": {
    readonly validate: (
      value: unknown,
    ) =>
      | { readonly value: T; readonly issues?: undefined }
      | { readonly issues: readonly { readonly message?: string }[] }
      | Promise<
          | { readonly value: T; readonly issues?: undefined }
          | { readonly issues: readonly { readonly message?: string }[] }
        >;
  };
}

/** JSON in the `data` field. This is the default codec. */
export class JsonCodec<T = unknown> implements Codec<T> {
  encode(body: T): string {
    try {
      const text = JSON.stringify(body);
      if (text === undefined) {
        throw new PublishError("body cannot be encoded as JSON");
      }
      return text;
    } catch (error) {
      if (error instanceof PublishError) {
        throw error;
      }
      throw new PublishError("body cannot be encoded as JSON", { cause: error });
    }
  }

  decode(raw: string): T {
    try {
      return JSON.parse(raw) as T;
    } catch (error) {
      throw new DecodeError("body is not valid JSON", { cause: error });
    }
  }
}
