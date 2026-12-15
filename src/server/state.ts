import type { RequestRecord, Waiter } from "./model.js";

/**
 * Live coordination for one entrypoint URL in a server process.
 * Other installations and other server processes keep independent registries.
 */
export type CoordinationState = {
  readonly requests: Map<string, RequestRecord>;
  readonly waiters: Map<string, Waiter>;
  withNameMutex<T>(operation: () => Promise<T>): Promise<T>;
  withJournalMutex<T>(operation: () => Promise<T>): Promise<T>;
  presenceNow(): number;
  setPresenceClock(now?: () => number): void;
  reset(): void;
};

function defaultClock(): number {
  return performance.timeOrigin + performance.now();
}

export function createCoordinationState(): CoordinationState {
  const requests = new Map<string, RequestRecord>();
  const waiters = new Map<string, Waiter>();
  let nameChain: Promise<void> = Promise.resolve();
  let journalChain: Promise<void> = Promise.resolve();
  let clock: () => number = defaultClock;

  return {
    requests,
    waiters,
    withNameMutex: (operation) => {
      const run = nameChain.then(operation, operation);
      nameChain = run.then(
        () => undefined,
        () => undefined,
      );
      return run;
    },
    withJournalMutex: (operation) => {
      const run = journalChain.then(operation, operation);
      journalChain = run.then(
        () => undefined,
        () => undefined,
      );
      return run;
    },
    presenceNow: () => clock(),
    setPresenceClock: (now) => {
      clock = now ?? defaultClock;
    },
    reset: () => {
      for (const waiter of waiters.values()) {
        if (waiter.timer !== undefined) clearTimeout(waiter.timer);
        if (waiter.signal && waiter.onAbort) waiter.signal.removeEventListener("abort", waiter.onAbort);
      }
      waiters.clear();
      requests.clear();
      clock = defaultClock;
      nameChain = Promise.resolve();
      journalChain = Promise.resolve();
    },
  };
}
