import { SessionCommsError } from "./util.js";
import { MAX_RETAINED_REQUESTS } from "../rpc.js";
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
  acquireAdmission(targetID: string): () => void;
  acquireAsk(): () => void;
  claimToolInvocation(key: string, targetID: string): () => void;
  presenceNow(): number;
  setPresenceClock(now?: () => number): void;
  reset(): void;
};

function defaultClock(): number {
  return performance.timeOrigin + performance.now();
}

export function createCoordinationState(deliveryNow: () => number = defaultClock): CoordinationState {
  const requests = new Map<string, RequestRecord>();
  const waiters = new Map<string, Waiter>();
  let nameChain: Promise<void> = Promise.resolve();
  let journalChain: Promise<void> = Promise.resolve();
  let clock: () => number = defaultClock;
  // Preserve the existing 200-retained-request workload. Reject locally
  // before durable intent or native queueing; never drop admitted input.
  const MAX_TARGET_IN_FLIGHT = 256;
  const MAX_GLOBAL_IN_FLIGHT = 512;
  const BURST = 256;
  const REFILL_PER_MS = 32 / 1000;
  const MAX_TARGETS = 1024;
  // Reserve completed-record space at claim time. A single recipient cannot
  // exhaust the shared registry, even if it never stops sending.
  // 256 + 32 * 300 = 9,856 normal admissions per five minutes.
  const MAX_TARGET_INVOCATIONS = 10_240;
  const MAX_INVOCATIONS = 65_536;
  const INVOCATION_TTL_MS = 5 * 60_000;
  const targets = new Map<string, { active: number; tokens: number; at: number }>();
  const activeInvocations = new Map<string, string>();
  const completedInvocations = new Map<string, { targetID: string; doneAt: number }>();
  const invocationCounts = new Map<string, number>();
  const activeInvocationCounts = new Map<string, number>();
  let lastDeliveryTime = 0;
  const nowForDelivery = (): number => {
    const now = deliveryNow();
    if (Number.isFinite(now)) lastDeliveryTime = Math.max(lastDeliveryTime, now);
    return lastDeliveryTime;
  };
  function decrement(counts: Map<string, number>, id: string): void {
    const count = (counts.get(id) ?? 0) - 1;
    if (count > 0) counts.set(id, count);
    else counts.delete(id);
  }
  function increment(counts: Map<string, number>, id: string): void {
    counts.set(id, (counts.get(id) ?? 0) + 1);
  }
  let active = 0;
  let activeAsks = 0;
  let generation = 0;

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
    acquireAdmission: (targetID) => {
      const now = nowForDelivery();
      for (const [id, slot] of targets) {
        if (slot.active === 0 && now - slot.at >= BURST / REFILL_PER_MS) targets.delete(id);
      }
      let slot = targets.get(targetID);
      if (!slot) {
        if (targets.size >= MAX_TARGETS) {
          throw new SessionCommsError("Delivery capacity reached; this message was not sent. Retry later.");
        }
        slot = { active: 0, tokens: BURST, at: now };
        targets.set(targetID, slot);
      }
      slot.tokens = Math.min(BURST, slot.tokens + Math.max(0, now - slot.at) * REFILL_PER_MS);
      slot.at = now;
      if (active >= MAX_GLOBAL_IN_FLIGHT || slot.active >= MAX_TARGET_IN_FLIGHT || slot.tokens < 1) {
        throw new SessionCommsError("Delivery rate or concurrency limit reached; this message was not sent. Retry later.");
      }
      slot.tokens -= 1;
      slot.active += 1;
      active += 1;
      const epoch = generation;
      let released = false;
      return () => {
        if (released || epoch !== generation) return;
        released = true;
        slot.active -= 1;
        active -= 1;
      };
    },
    acquireAsk: () => {
      if (activeAsks >= MAX_RETAINED_REQUESTS) {
        throw new SessionCommsError(`Too many pending asks (limit ${MAX_RETAINED_REQUESTS}). Wait for a reply, timeout, or abort before asking again.`);
      }
      activeAsks += 1;
      const epoch = generation;
      let released = false;
      return () => {
        if (released || epoch !== generation) return;
        released = true;
        activeAsks -= 1;
      };
    },
    claimToolInvocation: (key, targetID) => {
      const now = nowForDelivery();
      // Completion order is monotonic. Expire only the oldest eligible entries;
      // never evict a live operation or a still-protected completed identity.
      for (const [id, record] of completedInvocations) {
        if (now - record.doneAt < INVOCATION_TTL_MS) break;
        completedInvocations.delete(id);
        decrement(invocationCounts, record.targetID);
      }
      if (activeInvocations.has(key) || completedInvocations.has(key)) {
        throw new SessionCommsError("Duplicate tool invocation; no new message was sent. Inspect pending/status for the original request before retrying.");
      }
      if ((activeInvocationCounts.get(targetID) ?? 0) >= MAX_TARGET_IN_FLIGHT ||
          activeInvocations.size >= MAX_GLOBAL_IN_FLIGHT ||
          (invocationCounts.get(targetID) ?? 0) >= MAX_TARGET_INVOCATIONS ||
          activeInvocations.size + completedInvocations.size >= MAX_INVOCATIONS) {
        throw new SessionCommsError("Tool invocation tracking capacity reached; no message was sent. Retry later.");
      }
      activeInvocations.set(key, targetID);
      increment(invocationCounts, targetID);
      increment(activeInvocationCounts, targetID);
      const epoch = generation;
      let released = false;
      return () => {
        if (released || epoch !== generation) return;
        released = true;
        activeInvocations.delete(key);
        decrement(activeInvocationCounts, targetID);
        // The space was reserved at claim time; this transition cannot overflow.
        completedInvocations.set(key, { targetID, doneAt: nowForDelivery() });
      };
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
      generation += 1;
      targets.clear();
      activeInvocations.clear();
      completedInvocations.clear();
      invocationCounts.clear();
      activeInvocationCounts.clear();
      lastDeliveryTime = 0;
      active = 0;
      activeAsks = 0;
      clock = defaultClock;
      nameChain = Promise.resolve();
      journalChain = Promise.resolve();
    },
  };
}
