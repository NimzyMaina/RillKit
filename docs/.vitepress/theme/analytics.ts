/**
 * Optional docs analytics.
 *
 * `scripts/build-docs.mjs` injects the Umami scripts only when the deployment sets
 * `UMAMI_SCRIPT_URL` and `UMAMI_WEBSITE_ID` (GitHub Actions repository variables). Everywhere else
 * `window.umami` is absent and these calls do nothing, so forks stay untracked.
 */

type EventData = Record<string, string | number | boolean | null | undefined>

type Umami = {
  track: (name: string, data?: EventData) => void
}

/** Sends an event when analytics is enabled; a no-op in local dev or when it is off. */
export function track(name: string, data?: EventData): void {
  if (typeof window === 'undefined') return
  const umami = (window as Window & { umami?: Umami }).umami
  umami?.track(name, data)
}
