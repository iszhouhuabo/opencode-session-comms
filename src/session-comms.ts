import { Plugin } from "@opencode/plugin";
import { createPlugin as createCorePlugin } from "./server/plugin.js";
import { SessionCommsService as CoreSessionCommsService } from "./server/service.js";
import { createCoordinationState, type CoordinationState } from "./server/state.js";
import { runToolAction as runToolActionCore } from "./server/tool.js";
import type { Context, Origin } from "./server/model.js";

// OpenCode can evaluate one installed entrypoint separately for each project in
// the same server process. Share live correlation for that exact entrypoint;
// a different module URL (another install or server process) stays isolated.
const coordinationKey = Symbol.for(`opencode-session-comms:coordination:${import.meta.url}`);
const processState = globalThis as unknown as Record<symbol, CoordinationState | undefined>;
const coordination = (processState[coordinationKey] ??= createCoordinationState());

export { SessionCommsError } from "./server/util.js";
export {
  loadAliases,
  listSessions,
  resolveSession,
  rosterEntry,
} from "./server/sessions.js";
export {
  formatEnvelope,
  formatPeerMessage,
  formatPending,
  formatQueued,
  formatReceipt,
  formatSessionList,
  formatSessionStatus,
} from "./server/format.js";
export type { PeerEnvelope } from "./server/model.js";

/** Services from the same entrypoint URL share live coordination within one host. */
export class SessionCommsService extends CoreSessionCommsService {
  constructor(ctx: Context) {
    super(ctx, coordination);
  }
}

export function resetSessionCommsRegistryForTests(): void {
  coordination.reset();
}

export function setPresenceClockForTests(now?: () => number): void {
  coordination.setPresenceClock(now);
}

export async function runToolAction(
  ctx: Context,
  raw: unknown,
  sessionID: string,
  origin: Origin = {},
  service: SessionCommsService = new SessionCommsService(ctx),
  signal?: AbortSignal,
): Promise<string> {
  return runToolActionCore(ctx, raw, sessionID, origin, service, signal);
}

export function createPlugin(): Plugin.Plugin {
  return createCorePlugin({ serviceFactory: (ctx) => new SessionCommsService(ctx) });
}

export default Plugin.define(createPlugin());
