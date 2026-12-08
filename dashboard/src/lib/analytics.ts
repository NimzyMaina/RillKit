/**
 * Optional dashboard analytics.
 *
 * The server injects the Umami scripts only for deployments that set
 * `RILLKIT_SERVER_UMAMI_SCRIPT_URL` and `RILLKIT_SERVER_UMAMI_WEBSITE_ID` (see `server/README.md`).
 * Everywhere else `window.umami` is absent and these calls do nothing, so running the demo on
 * your own never sends events to someone else's instance.
 */

type EventData = Record<string, string | number | boolean | null | undefined>;

type Umami = {
  track: (name: string, data?: EventData) => void;
};

/** Sends an event when analytics is enabled; a no-op in mock mode, dev, or when it is off. */
export function track(name: string, data?: EventData): void {
  if (typeof window === "undefined") return;
  const umami = (window as Window & { umami?: Umami }).umami;
  umami?.track(name, data);
}
