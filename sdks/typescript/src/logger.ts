export interface Logger {
  debug(message: string, ...args: unknown[]): void;
  info(message: string, ...args: unknown[]): void;
  warn(message: string, ...args: unknown[]): void;
  error(message: string, ...args: unknown[]): void;
}

const LEVELS = { debug: 10, info: 20, warn: 30, error: 40 } as const;
type Level = keyof typeof LEVELS;

/** A small console logger, level from RILLKIT_LOG_LEVEL (default "warn"). */
export function createLogger(levelName = process.env.RILLKIT_LOG_LEVEL ?? "warn"): Logger {
  const threshold =
    LEVELS[
      (levelName.toLowerCase() as Level) in LEVELS ? (levelName.toLowerCase() as Level) : "warn"
    ];
  return {
    debug: (message, ...args) => {
      if (threshold <= LEVELS.debug) console.debug(message, ...args);
    },
    info: (message, ...args) => {
      if (threshold <= LEVELS.info) console.info(message, ...args);
    },
    warn: (message, ...args) => {
      if (threshold <= LEVELS.warn) console.warn(message, ...args);
    },
    error: (message, ...args) => {
      if (threshold <= LEVELS.error) console.error(message, ...args);
    },
  };
}
