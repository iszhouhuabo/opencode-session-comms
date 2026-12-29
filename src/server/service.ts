import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import {
  DEFAULT_ASK_TIMEOUT_MS,
  MAX_ACTIVITY_CHARS,
  MAX_ASK_TIMEOUT_MS,
  MAX_PRESENCE_INSTANCES,
  MAX_PRESENCE_SESSIONS,
  MAX_RETAINED_REQUESTS,
  MAX_SUMMARY_CHARS,
  MAX_TASK_CHARS,
  MAX_TEXT_CHARS,
  PRESENCE_LEASE_MS,
  type Attachment,
  type PresenceOutput,
  type Receipt,
  type RequestKind,
  type StagedImage,
} from "../rpc.js";
import {
  ACTIVITY_SESSION_ID,
  ACTIVITY_VERSION,
  ALIAS_PATTERN,
  DIRECT_AUTH_KEY_PREFIX,
  DIRECT_AUTH_VERSION,
  FULL_SESSION_ID,
  INSTANCE_ID,
  JOURNAL_KEY_PREFIX,
  MAX_PAGES,
  MAX_RECEIVED_IMAGES,
  MESSAGE_ID,
  PAGE_LIMIT,
  RECEIVED_IMAGE_KEY_PREFIX,
  RECEIVED_IMAGE_TTL_MS,
  RECEIVED_IMAGE_VERSION,
  REQUEST_ID,
  SESSION_REF,
  type PendingAction,
} from "./constants.js";
import { activityKey, loadActivities, parseActivity, pruneActivities } from "./activity.js";
import { formatEnvelope, formatPeerText } from "./format.js";
import {
  matchesAskMessage,
  parseReceivedImage,
  receivedImageKey,
  receivedMetadataMatches,
  selectLatestSendImage,
  selectLatestSharedImage,
  selectLatestUserImage,
  selectReceivedImage,
  selectSendImage,
  selectSharedImageIfMarked,
  selectStagedImage,
  type ReceivedImageRecord,
  type SelectedImage,
} from "./image-reply.js";
import { journalKey, journalOf, parseJournal, recover } from "./journal.js";
import type {
  Activity,
  AskResult,
  Context,
  EnvelopeKind,
  Origin,
  PeerEnvelope,
  RequestRecord,
  SessionSummary,
  StagedImageProposal,
  Waiter,
} from "./model.js";
import {
  connectedSessionIDs,
  purgePresence,
  readPresence,
  removePresence,
  writePresence,
} from "./presence.js";
import {
  currentSession,
  listSessions,
  loadAliases,
  readAliasRecord,
  removeAliasRecord,
  resolveSession,
  senderOf,
  senderSession,
  writeAliasRecord,
} from "./sessions.js";
import type { CoordinationState } from "./state.js";
import { SessionCommsError, boundedText, messageOf, newID, parseReplyImage, preview, quote, replyText, requiredText } from "./util.js";

type Admission = {
  request: RequestRecord;
  envelope: PeerEnvelope;
  kind: RequestKind;
  targetID: string;
  senderID: string;
  label: string;
  /** Deterministic native inbox ID for a direct image send. */
  nativeMessageID?: string;
  /** Resolves the one authorized image after the durable intent write. */
  resolveImage?: () => Promise<ImageSource>;
  /** Durable proof that this admission delivered a Session Comms image. */
  provenance?: ImageProvenance;
  /** Verified identity of the preflight source; recorded before the final revalidation. */
  provenanceSource?: ImageIdentity;
  /** Durably consumes the one-shot authorization before the queue call. */
  consume?: () => Promise<void>;
  onRetained?: () => void;
  onFailure?: () => void;
};

/** Validated image bytes plus the identity used for admission proof. */
type ImageIdentity = {
  readonly mime: string;
  readonly digest: string;
};

type ImageSource = ImageIdentity & {
  readonly dataUrl: string;
};

type ImageProvenance = {
  readonly messageID: string;
  readonly recipientID: string;
  readonly kind: "message" | "reply";
  readonly requestID: string;
  readonly senderID: string;
};

type PeerMessageMetadata = {
  readonly requestID: string;
  readonly senderSessionID: string;
  readonly kind: EnvelopeKind;
  readonly inboxMessageID?: string;
};

const PEER_METADATA_KINDS: ReadonlySet<string> = new Set<EnvelopeKind>([
  "message",
  "ask",
  "reply",
  "handover",
  "receipt",
  "cancel-request",
]);

/** Parses only metadata this plugin writes when queueing a peer message. */
function peerMessageMetadata(message: unknown): PeerMessageMetadata | undefined {
  if (!message || typeof message !== "object" || Array.isArray(message)) return undefined;
  const record = message as Record<string, unknown>;
  if (record.role !== "user" && record.type !== "user") return undefined;
  const raw = record.metadata;
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const metadata = raw as Record<string, unknown>;
  if (metadata.source !== "opencode-session-comms") return undefined;
  if (typeof metadata.requestID !== "string" || !REQUEST_ID.test(metadata.requestID)) {
    return undefined;
  }
  if (
    typeof metadata.senderSessionID !== "string" ||
    !SESSION_REF.test(metadata.senderSessionID)
  ) {
    return undefined;
  }
  if (typeof metadata.kind !== "string" || !PEER_METADATA_KINDS.has(metadata.kind)) {
    return undefined;
  }
  if (
    metadata.inboxMessageID !== undefined &&
    (typeof metadata.inboxMessageID !== "string" || !MESSAGE_ID.test(metadata.inboxMessageID))
  ) {
    return undefined;
  }
  return {
    requestID: metadata.requestID,
    senderSessionID: metadata.senderSessionID,
    kind: metadata.kind as EnvelopeKind,
    ...(metadata.inboxMessageID === undefined
      ? {}
      : { inboxMessageID: metadata.inboxMessageID }),
  };
}

const DIRECT_SEND_DOMAIN = "opencode-session-comms/direct-image-send/v1";
const DIRECT_INBOX_DOMAIN = "opencode-session-comms/direct-image-inbox/v1";

/** 2.3.0 is the first host that attaches routing metadata to context messages. */
function supportsPeerContext(version: string): boolean {
  const match = /^v?(\d+)\.(\d+)/.exec(version.trim());
  if (!match) return false;
  const major = Number(match[1]);
  const minor = Number(match[2]);
  return major > 2 || (major === 2 && minor >= 3);
}

function directImageID(
  domain: string,
  sessionID: string,
  messageID: string,
  imageIndex: number,
  recipient: string,
): string {
  return createHash("sha256")
    .update(domain)
    .update("\0")
    .update(sessionID)
    .update("\0")
    .update(messageID)
    .update("\0")
    .update(String(imageIndex))
    .update("\0")
    .update(recipient)
    .digest("hex")
    .slice(0, 32);
}

type DirectAuthMarker = { readonly version: typeof DIRECT_AUTH_VERSION };

function isDirectAuthMarker(value: unknown): value is DirectAuthMarker {
  return (
    value !== null &&
    typeof value === "object" &&
    !Array.isArray(value) &&
    (value as Record<string, unknown>).version === DIRECT_AUTH_VERSION
  );
}

/** Identity and digest of one approved source. Bytes are never retained here. */
type AuthorizedImage = {
  readonly messageID: string;
  readonly imageIndex: number;
  readonly mime: string;
  readonly digest: string;
  readonly sourceText?: string;
  readonly fileName?: string;
};

function fingerprintOf(selected: SelectedImage): AuthorizedImage {
  return {
    messageID: selected.messageID,
    imageIndex: selected.imageIndex,
    mime: selected.mime,
    digest: selected.digest,
    ...(selected.sourceText === undefined ? {} : { sourceText: selected.sourceText }),
    ...(selected.fileName === undefined ? {} : { fileName: selected.fileName }),
  };
}

function imageIdentity(dataUrl: string): ImageSource {
  const match = /^data:([^;]+);base64,/.exec(dataUrl);
  if (!match) throw new SessionCommsError("The image is not a base64 data URL.");
  return {
    dataUrl,
    mime: match[1]!,
    digest: createHash("sha256").update(dataUrl).digest("hex"),
  };
}

function identityOf(selected: SelectedImage): ImageSource {
  return { dataUrl: selected.dataUrl, mime: selected.mime, digest: selected.digest };
}

function verifiedAskIn(messages: readonly unknown[], request: RequestRecord): boolean {
  return messages.some(
    (message) =>
      message !== null &&
      typeof message === "object" &&
      matchesAskMessage(message as Parameters<typeof matchesAskMessage>[0], request),
  );
}

type Delivery = {
  action: "reply" | "acknowledge" | "cancel";
  envelope: PeerEnvelope;
  kind: EnvelopeKind;
  recipientID: string;
  senderID: string;
  intent: string;
  subject: string;
  /** A native attachment URI. Never persisted, echoed, or included in the envelope. */
  image?: string;
  /** A one-shot staged proposal, revalidated after the durable intent write. */
  staged?: StagedImageProposal;
  /** A structured image ask, revalidated after the durable intent write. */
  authorized?: AuthorizedImage;
  /** An exact received-image handle, revalidated after the durable intent write. */
  received?: string;
  /** Verified identity of the preflight source; recorded before the final revalidation. */
  preflight?: ImageIdentity;
  /** Calling tool message used to locate the received image. */
  anchor?: string;
  /** Pre-bound native message ID for a reply that carries an image. */
  nativeMessageID?: string;
  /** Tool abort signal, checked immediately before the queue call. */
  signal?: AbortSignal;
};

/**
 * A present snapshot, including an empty one, is authoritative over the legacy
 * route. Absent means the payload is a legacy single-session registration.
 * Presence is advisory: malformed or duplicate tab entries are filtered, and
 * existence is not rechecked for each open tab on every heartbeat.
 */
function snapshotSessionIDs(values: readonly string[] | undefined): string[] | undefined {
  if (values === undefined) return undefined;
  const sessionIDs: string[] = [];
  for (const value of values) {
    if (!FULL_SESSION_ID.test(value)) continue;
    if (!sessionIDs.includes(value)) sessionIDs.push(value);
    if (sessionIDs.length >= MAX_PRESENCE_SESSIONS) break;
  }
  return sessionIDs;
}

function requireRevision(revision: number | undefined): void {
  if (revision !== undefined && (!Number.isSafeInteger(revision) || revision < 0)) {
    throw new SessionCommsError("revision must be a non-negative integer.");
  }
}

/** A staged image expires well before its request is likely to be pruned. */
const STAGED_IMAGE_TTL_MS = 10 * 60_000;

function sameToken(left: string, right: string): boolean {
  const a = Buffer.from(left, "utf8");
  const b = Buffer.from(right, "utf8");
  return a.length === b.length && timingSafeEqual(a, b);
}

/**
 * Local coordination state for one plugin instance. Pending asks live only in memory.
 * Retained request records are bounded and pruned oldest-first once they are not awaited.
 */
export class SessionCommsService {
  private readonly ctx: Context;
  private readonly coordination: CoordinationState;
  private readonly token = Symbol("opencode-session-comms-service");
  private emitChanged: ((receipt: Receipt) => Promise<void>) | undefined;
  private disposed = false;
  private readonly ownedPresence = new Set<string>();
  private hydration: Promise<void> | undefined;

  private get requests(): Map<string, RequestRecord> {
    return this.coordination.requests;
  }

  private get waiters(): Map<string, Waiter> {
    return this.coordination.waiters;
  }

  constructor(ctx: Context, coordination: CoordinationState) {
    this.ctx = ctx;
    this.coordination = coordination;
  }

  /** Loads durable request state once per instance. Never restores waiters or timers. */
  init(): Promise<void> {
    return (this.hydration ??= this.hydrate());
  }

  private async hydrate(): Promise<void> {
    await this.coordination.withJournalMutex(async () => {
      const records: ReturnType<typeof recover>[] = [];
      let cursor: string | undefined;
      for (let page = 0; page < MAX_PAGES; page += 1) {
        const result = await this.ctx.storage.scan({
          prefix: JOURNAL_KEY_PREFIX,
          limit: PAGE_LIMIT,
          ...(cursor === undefined ? {} : { after: cursor }),
        });
        for (const entry of result.entries) {
          const record = parseJournal(entry.key, entry.value);
          if (record) records.push(recover(record));
        }
        const next = result.next;
        if (!next || next === cursor) break;
        cursor = next;
      }
      records.sort((left, right) => left.createdAt - right.createdAt);
      for (const request of records) {
        if (this.requests.has(request.id)) continue;
        this.requests.set(request.id, request);
        if (request.uncertain !== undefined) {
          try {
            await this.ctx.storage.set(journalKey(request.id), journalOf(request) as never);
          } catch {
            // The in-memory record stays uncertain; the durable intent stays unconverted.
          }
        }
      }
      await this.pruneLocked();
    });
  }

  private async write(request: RequestRecord): Promise<void> {
    const record = journalOf(request);
    await this.coordination.withJournalMutex(() =>
      this.ctx.storage.set(journalKey(request.id), record as Parameters<Context["storage"]["set"]>[1]),
    );
  }

  private async tryWrite(request: RequestRecord): Promise<void> {
    try {
      await this.write(request);
    } catch {
      // The caller is already reporting an unconfirmed or failed action.
    }
  }

  /** Durable intent must exist before a queue call, or the action does not start. */
  private async intent(request: RequestRecord, action: PendingAction, label: string): Promise<void> {
    request.pending = action;
    request.uncertain = undefined;
    try {
      await this.write(request);
    } catch (error) {
      request.pending = undefined;
      throw new SessionCommsError(
        `${label} was not sent because its durable journal entry could not be written: ${messageOf(error)}`,
      );
    }
  }

  /** Records that a pre-admission rejection is known not sent, or reports uncleanable intent. */
  private async rejectKnownNotSent(
    request: RequestRecord,
    subject: string,
    error: unknown,
    markFailed = false,
  ): Promise<never> {
    const reason = messageOf(error);
    const notSent = `${subject} was not sent: ${reason}`;
    request.pending = undefined;
    request.uncertain = undefined;
    if (markFailed) {
      request.state = "failed";
      request.failure = reason;
      request.inFlight = false;
    }
    try {
      await this.write(request);
    } catch {
      request.failure = `${subject} was not sent, but its durable cleanup could not be recorded.`;
      await this.emit(request);
      throw new SessionCommsError(
        `${notSent}. The durable cleanup could not be recorded; after a restart this request may be reported as unresolved. Do not resend automatically.`,
      );
    }
    await this.emit(request);
    await this.prune();
    throw new SessionCommsError(notSent);
  }

  /** Confirms a completed transition. A storage failure cannot be reported as durable success. */
  private async confirm(request: RequestRecord, label: string): Promise<void> {
    request.pending = undefined;
    request.uncertain = undefined;
    try {
      await this.write(request);
    } catch (error) {
      request.failure = `Durable receipt could not be recorded: ${messageOf(error)}`;
      await this.emit(request);
      throw new SessionCommsError(
        `${label} completed but its durable receipt could not be recorded: ${messageOf(error)}. Do not resend blindly.`,
      );
    }
  }

  setEmitter(emit: (receipt: Receipt) => Promise<void>): void {
    this.emitChanged = emit;
  }

  async dispose(): Promise<void> {
    if (this.disposed) return;
    this.disposed = true;
    this.emitChanged = undefined;
    for (const request of this.requests.values()) {
      if (request.stagedImage?.owner === this.token) request.stagedImage = undefined;
    }
    for (const [requestID, waiter] of this.waiters) {
      if (waiter.owner !== this.token) continue;
      const request = this.requests.get(requestID);
      if (request) {
        this.settle(requestID, { status: "aborted", request });
      } else {
        if (waiter.timer !== undefined) clearTimeout(waiter.timer);
        if (waiter.signal && waiter.onAbort) waiter.signal.removeEventListener("abort", waiter.onAbort);
        waiter.settled = true;
        this.waiters.delete(requestID);
      }
    }
    for (const [requestID, request] of this.requests) {
      if (request.owner === this.token) this.requests.delete(requestID);
    }
    const owned = [...this.ownedPresence];
    this.ownedPresence.clear();
    if (owned.length === 0) return;
    try {
      const now = this.coordination.presenceNow();
      for (const instanceID of owned) await removePresence(this.ctx, instanceID, undefined, now);
    } catch {
      // The 45-second lease bounds a lease left by an unconfirmed cleanup write.
    }
  }

  receiptOf(request: RequestRecord): Receipt {
    return {
      requestId: request.id,
      kind: request.kind,
      from: request.from,
      to: request.to,
      state: request.state,
      createdAt: request.createdAt,
      ...(request.admissionID === undefined ? {} : { admissionID: request.admissionID }),
      ...(request.acknowledgedAt === undefined ? {} : { acknowledgedAt: request.acknowledgedAt }),
      ...(request.repliedAt === undefined ? {} : { repliedAt: request.repliedAt }),
      ...(request.cancelRequestedAt === undefined
        ? {}
        : { cancelRequestedAt: request.cancelRequestedAt }),
      ...(request.replyPreview === undefined ? {} : { replyPreview: request.replyPreview }),
      ...(request.failure === undefined ? {} : { failure: request.failure }),
    };
  }

  receiptsFor(sessionID: string): Receipt[] {
    return [...this.requests.values()]
      .filter((request) => request.from === sessionID || request.to === sessionID)
      .map((request) => this.receiptOf(request));
  }

  async pending(sessionID: string): Promise<{ outgoing: Receipt[]; incoming: Receipt[] }> {
    await this.init();
    return {
      outgoing: [...this.requests.values()]
        .filter((request) => request.from === sessionID)
        .map((request) => this.receiptOf(request)),
      incoming: [...this.requests.values()]
        .filter((request) => request.to === sessionID)
        .map((request) => this.receiptOf(request)),
    };
  }

  /**
   * Asks for this session that still await an answer, including one whose queue
   * admission is in flight with its pre-bound message ID. Used only to scope
   * reply guidance alongside context-event metadata; never as authorization or
   * as a source of peer text.
   */
  openAsks(sessionID: string): RequestRecord[] {
    return [...this.requests.values()].filter(
      (request) =>
        request.kind === "ask" &&
        request.to === sessionID &&
        request.messageID !== undefined &&
        request.replyInFlight !== true &&
        (request.pending === undefined || request.pending === "admission") &&
        request.uncertain === undefined &&
        request.state !== "replied" &&
        request.state !== "cancel-requested" &&
        request.state !== "failed" &&
        request.state !== "uncertain",
    );
  }

  /**
   * Bounded model-only correlation for one verified peer message. An image
   * handle is read only when this exact message advertises one and the stored
   * provenance agrees; that hint does not depend on receipt retention. Other
   * correlation uses a retained receipt. Peer text is never read here.
   */
  async peerHint(
    sessionID: string,
    message: unknown,
  ): Promise<{ requestID: string; kind: EnvelopeKind; imageMessageID?: string } | undefined> {
    const metadata = peerMessageMetadata(message);
    if (!metadata) return undefined;
    const imageMessageID = await this.verifiedImageHint(sessionID, message, metadata);
    if (imageMessageID !== undefined) {
      return { requestID: metadata.requestID, kind: metadata.kind, imageMessageID };
    }
    const request = this.peerRequestFor(sessionID, message, metadata);
    if (!request) return undefined;
    return { requestID: request.id, kind: metadata.kind };
  }

  /** Exact receipt and delivered-message shape for one peer message; never authorization. */
  private peerRequestFor(
    sessionID: string,
    message: unknown,
    metadata: PeerMessageMetadata,
  ): RequestRecord | undefined {
    const request = this.requests.get(metadata.requestID);
    if (!request) return undefined;
    // Receipts and replies travel back from the original target to the original sender.
    if (metadata.kind === "receipt" || metadata.kind === "reply") {
      return request.from === sessionID && request.to === metadata.senderSessionID
        ? request
        : undefined;
    }
    if (request.to !== sessionID || request.from !== metadata.senderSessionID) return undefined;
    if (metadata.kind === "cancel-request") return request;
    if (request.kind !== metadata.kind) return undefined;
    if (metadata.kind === "ask") {
      return this.openAsks(sessionID).includes(request) &&
        (message as { readonly id?: unknown }).id === request.messageID
        ? request
        : undefined;
    }
    return request;
  }

  /** Reads one exact advertised handle; expired, foreign, or mismatched records omit guidance. */
  private async verifiedImageHint(
    sessionID: string,
    message: unknown,
    metadata: PeerMessageMetadata,
  ): Promise<string | undefined> {
    const handle = metadata.inboxMessageID;
    if (handle === undefined) return undefined;
    if (metadata.kind !== "message" && metadata.kind !== "reply") return undefined;
    if ((message as { readonly id?: unknown }).id !== handle) return undefined;
    let record: ReceivedImageRecord;
    try {
      record = await this.receivedImageOf(handle);
    } catch {
      return undefined;
    }
    if (record.recipientID !== sessionID || record.requestID !== metadata.requestID) {
      return undefined;
    }
    if (!receivedMetadataMatches((message as { readonly metadata?: unknown }).metadata, record)) {
      return undefined;
    }
    return handle;
  }

  /**
   * Durably claims one direct-image authorization. The marker is independent of
   * receipt retention and is never swept. Clearing all plugin storage resets it.
   * A claim precedes the queue call, so a later known-not-sent outcome still
   * requires a fresh user prompt.
   */
  private async consumeDirectAuthorization(requestID: string): Promise<void> {
    const key = `${DIRECT_AUTH_KEY_PREFIX}${requestID}`;
    await this.coordination.withJournalMutex(async () => {
      let existing: unknown;
      try {
        existing = await this.ctx.storage.get(key);
      } catch (error) {
        throw new SessionCommsError(
          `Direct image authorization state could not be read: ${messageOf(error)}`,
        );
      }
      if (existing !== undefined) {
        if (isDirectAuthMarker(existing)) {
          throw new SessionCommsError(
            "This image send authorization was already used or is still being processed. Send a fresh user message with a new directive.",
          );
        }
        throw new SessionCommsError(
          "Direct image authorization state is malformed; the image was not sent.",
        );
      }
      try {
        await this.ctx.storage.set(
          key,
          { version: DIRECT_AUTH_VERSION } as Parameters<Context["storage"]["set"]>[1],
        );
      } catch (error) {
        throw new SessionCommsError(
          `Direct image authorization could not be recorded: ${messageOf(error)}`,
        );
      }
    });
  }

  /**
   * Records durable proof for one admitted image. No bytes or paths are stored.
   * Live records are trimmed before each write; failing to prune a live record
   * fails the admission. Expired records are rejected on read even if removal fails.
   */
  private async registerReceivedImage(
    provenance: ImageProvenance,
    source: ImageIdentity,
  ): Promise<void> {
    const record: ReceivedImageRecord = {
      version: RECEIVED_IMAGE_VERSION,
      messageID: provenance.messageID,
      recipientID: provenance.recipientID,
      kind: provenance.kind,
      requestID: provenance.requestID,
      senderID: provenance.senderID,
      mime: source.mime,
      digest: source.digest,
      createdAt: Date.now(),
    };
    await this.coordination.withJournalMutex(async () => {
      const now = Date.now();
      const result = await this.ctx.storage.scan({
        prefix: RECEIVED_IMAGE_KEY_PREFIX,
        limit: MAX_RECEIVED_IMAGES * 2,
      });
      const existing = result.entries
        .map((entry) => parseReceivedImage(entry.key, entry.value))
        .filter((entry): entry is ReceivedImageRecord => entry !== undefined)
        .sort((left, right) => left.createdAt - right.createdAt);
      const expired = existing.filter((entry) => entry.createdAt + RECEIVED_IMAGE_TTL_MS <= now);
      const live = existing.filter((entry) => entry.createdAt + RECEIVED_IMAGE_TTL_MS > now);
      const excess = Math.max(0, live.length - (MAX_RECEIVED_IMAGES - 1));
      for (const stale of expired) {
        try {
          await this.ctx.storage.remove(receivedImageKey(stale.messageID));
        } catch {
          // Expiry still rejects these records on lookup.
        }
      }
      // Live trimming must succeed or the admitted-count bound is not real.
      for (const stale of live.slice(0, excess)) {
        await this.ctx.storage.remove(receivedImageKey(stale.messageID));
      }
      await this.ctx.storage.set(
        receivedImageKey(record.messageID),
        record as Parameters<Context["storage"]["set"]>[1],
      );
    });
  }

  /** Reads one exact handle. Expired or malformed records fail closed. */
  private async receivedImageOf(messageID: string): Promise<ReceivedImageRecord> {
    let value: unknown;
    try {
      value = await this.ctx.storage.get(receivedImageKey(messageID));
    } catch (error) {
      throw new SessionCommsError(
        `The received image record could not be read: ${messageOf(error)}`,
      );
    }
    if (value === undefined) {
      throw new SessionCommsError(
        "The received image reference is unknown or expired; the image was not sent.",
      );
    }
    const record = parseReceivedImage(receivedImageKey(messageID), value);
    if (!record) {
      throw new SessionCommsError(
        "The received image record is malformed; the image was not sent.",
      );
    }
    if (record.createdAt + RECEIVED_IMAGE_TTL_MS <= Date.now()) {
      try {
        await this.ctx.storage.remove(receivedImageKey(messageID));
      } catch {
        // Ignored: expiry already rejects the record.
      }
      throw new SessionCommsError(
        "The received image reference is unknown or expired; the image was not sent.",
      );
    }
    return record;
  }

  /** Resolves a handle only for its recorded recipient at the current tool anchor. */
  private async verifyReceivedImage(
    messageID: string,
    sessionID: string,
    anchor: string,
  ): Promise<SelectedImage> {
    const record = await this.receivedImageOf(messageID);
    if (record.recipientID !== sessionID) {
      throw new SessionCommsError(
        "That received image was addressed to another session; the image was not sent.",
      );
    }
    const messages = await this.ctx.session.context({ sessionID });
    return selectReceivedImage(messages, anchor, messageID, record);
  }

  /** Only an exact ask retained for this recipient is a trusted peer admission. */
  private verifiedPeerAdmission(message: unknown, sessionID: string): boolean {
    if (!message || typeof message !== "object") return false;
    for (const request of this.requests.values()) {
      if (request.kind !== "ask" || request.to !== sessionID) continue;
      if (matchesAskMessage(message as Parameters<typeof matchesAskMessage>[0], request)) {
        return true;
      }
    }
    return false;
  }

  async list(
    directory: string | undefined,
    archived: boolean | undefined,
    connectedOnly = false,
  ): Promise<SessionSummary[]> {
    const sessions = await listSessions(this.ctx, {
      ...(directory ? { directory } : {}),
      ...(archived === undefined ? {} : { archived }),
    });
    if (!connectedOnly) return sessions;
    const connected = await connectedSessionIDs(this.ctx, this.coordination.presenceNow());
    return sessions.filter((session) => connected.has(session.id));
  }

  activities(): Promise<Map<string, Activity>> {
    return loadActivities(this.ctx);
  }

  /** Explicit caller-owned activity. Absent or blank text clears it. No CAS: last update wins. */
  async setActivity(
    sessionID: string,
    text: string | undefined,
  ): Promise<{ activity: Activity | null; changed: boolean }> {
    if (!ACTIVITY_SESSION_ID.test(sessionID)) {
      throw new SessionCommsError("Current session ID cannot store activity.");
    }
    const key = activityKey(sessionID);
    const existing = parseActivity(key, await this.ctx.storage.get(key));
    const next = text?.trim() ?? "";
    if (!next) {
      if (!existing) return { activity: null, changed: false };
      await this.ctx.storage.remove(key);
      return { activity: null, changed: true };
    }
    if (next.length > MAX_ACTIVITY_CHARS) {
      throw new SessionCommsError(`Activity must not exceed ${MAX_ACTIVITY_CHARS} characters.`);
    }
    if (existing?.text === next) return { activity: existing, changed: false };
    if (!existing) await pruneActivities(this.ctx, sessionID);
    const activity: Activity = { sessionID, text: next, updatedAt: Date.now() };
    await this.ctx.storage.set(key, {
      version: ACTIVITY_VERSION,
      sessionID: activity.sessionID,
      text: activity.text,
      updatedAt: activity.updatedAt,
    } as Parameters<Context["storage"]["set"]>[1]);
    return { activity, changed: true };
  }

  /** Advisory only. A valid lease does not authenticate or authorize the session. */
  private async admitPresence(
    instanceID: string,
    sessionID: string | undefined,
    sessionIDs: readonly string[] | undefined,
    revision: number | undefined,
  ): Promise<PresenceOutput> {
    if (this.disposed) throw new SessionCommsError("Session Comms service is disposed; presence was not registered.");
    if (!INSTANCE_ID.test(instanceID)) {
      throw new SessionCommsError(
        "instanceID must be 1-64 non-space printable ASCII characters.",
      );
    }
    requireRevision(revision);
    const snapshot = snapshotSessionIDs(sessionIDs);
    let route: string | null = null;
    // A snapshot owns the connected set; the legacy route is validated only when absent.
    if (snapshot === undefined && sessionID !== undefined) {
      if (!FULL_SESSION_ID.test(sessionID)) {
        throw new SessionCommsError("sessionID must be a full session ID starting with ses_.");
      }
      try {
        await currentSession(this.ctx, sessionID);
      } catch {
        throw new SessionCommsError(`Session not found for presence: ${quote(sessionID)}.`);
      }
      if (this.disposed) {
        throw new SessionCommsError("Session Comms service is disposed; presence was not registered.");
      }
      route = sessionID;
    }
    const now = this.coordination.presenceNow();
    const expired: string[] = [];
    const leases = await readPresence(this.ctx, now, expired);
    if (this.disposed) {
      throw new SessionCommsError("Session Comms service is disposed; presence was not registered.");
    }
    // Expired or trimmed leases must not keep the local owner set growing.
    for (const ownedID of this.ownedPresence) {
      if (!leases.has(ownedID)) this.ownedPresence.delete(ownedID);
    }
    // Sequential capacity is preserved. The host has no compare-and-swap, so
    // concurrent admission can briefly exceed the limit by in-flight writes.
    if (!leases.has(instanceID) && leases.size >= MAX_PRESENCE_INSTANCES) {
      throw new SessionCommsError(
        `Presence registry is full (limit ${MAX_PRESENCE_INSTANCES}). Wait for an expired lease.`,
      );
    }
    for (const stale of expired) {
      if (stale === instanceID) continue;
      try {
        await purgePresence(this.ctx, stale, now);
      } catch {
        // Pruning is best effort; the stale key stays ignored by expiry.
      }
    }
    const written = await writePresence(
      this.ctx,
      instanceID,
      {
        sessionID: route,
        ...(snapshot === undefined ? {} : { sessionIDs: snapshot }),
        expiresAt: now + PRESENCE_LEASE_MS,
      },
      revision,
      now,
    );
    if (this.disposed) {
      if (written.applied) {
        try {
          await removePresence(this.ctx, instanceID, revision, now);
        } catch {
          // The lease still expires within the 45-second bound.
        }
      }
      throw new SessionCommsError("Session Comms service is disposed; presence was not registered.");
    }
    if (written.applied) this.ownedPresence.add(instanceID);
    return { instanceID, sessionID: written.sessionID };
  }

  registerPresence(
    instanceID: string,
    sessionID: string | undefined,
    sessionIDs?: readonly string[],
    revision?: number,
  ): Promise<PresenceOutput> {
    return this.admitPresence(instanceID, sessionID, sessionIDs, revision);
  }

  /** Heartbeat also registers, so a missing entry after a server reload recovers. */
  heartbeatPresence(
    instanceID: string,
    sessionID: string | undefined,
    sessionIDs?: readonly string[],
    revision?: number,
  ): Promise<PresenceOutput> {
    return this.admitPresence(instanceID, sessionID, sessionIDs, revision);
  }

  async unregisterPresence(instanceID: string, revision?: number): Promise<PresenceOutput> {
    if (!INSTANCE_ID.test(instanceID)) {
      throw new SessionCommsError(
        "instanceID must be 1-64 non-space printable ASCII characters.",
      );
    }
    requireRevision(revision);
    this.ownedPresence.delete(instanceID);
    await removePresence(this.ctx, instanceID, revision, this.coordination.presenceNow());
    return { instanceID, sessionID: null };
  }

  async status(sessionID: string, target: string | undefined): Promise<{
    session: SessionSummary;
    receipts: Receipt[];
  }> {
    await this.init();
    const session = target
      ? await resolveSession(this.ctx, target, {
          aliases: await loadAliases(this.ctx),
          allowArchived: true,
        })
      : await currentSession(this.ctx, sessionID);
    return { session, receipts: this.receiptsFor(sessionID) };
  }

  private retain(request: RequestRecord): void {
    request.owner = this.token;
    this.requests.set(request.id, request);
  }

  private async prune(): Promise<void> {
    if (this.requests.size <= MAX_RETAINED_REQUESTS) return;
    await this.coordination.withJournalMutex(() => this.pruneLocked());
  }

  /** Oldest-first retention. Durable entries are removed with their in-memory record. */
  private async pruneLocked(): Promise<void> {
    for (const [id, request] of this.requests) {
      if (this.requests.size <= MAX_RETAINED_REQUESTS) break;
      if (
        this.waiters.has(id) ||
        request.inFlight ||
        request.replyInFlight ||
        request.ackInFlight ||
        request.cancelInFlight ||
        request.pending !== undefined
      ) {
        continue;
      }
      this.requests.delete(id);
      try {
        await this.ctx.storage.remove(journalKey(id));
      } catch {
        // The bound still holds in memory; a stale durable key is recovered on the next start.
      }
    }
  }

  private async emit(request: RequestRecord): Promise<void> {
    if (!this.emitChanged) return;
    try {
      await this.emitChanged(this.receiptOf(request));
    } catch {
      // A picker event failure must not turn a completed protocol action into a false failure.
    }
  }

  private async assertPermission(
    sessionID: string,
    action: string,
    targetID: string,
    origin: Origin,
  ): Promise<void> {
    type AssertInput = Parameters<Context["permission"]["assert"]>[0];
    const assertInput: AssertInput = {
      sessionID: sessionID as AssertInput["sessionID"],
      action,
      resources: [targetID],
      save: [targetID],
      metadata: { action, ...(origin.via === undefined ? {} : { via: origin.via }) },
      ...(origin.agent ? { agent: origin.agent as AssertInput["agent"] } : {}),
      ...(origin.source ? { source: origin.source } : {}),
    };
    await this.ctx.permission.assert(assertInput);
  }

  private async resolveTarget(
    sessionID: string,
    target: string,
    directory: string | undefined,
    fullIDOnly = false,
  ): Promise<SessionSummary> {
    if (fullIDOnly && !FULL_SESSION_ID.test(target.trim())) {
      throw new SessionCommsError(
        `Agent send, ask, and handover require a full session ID from the roster. Received ${quote(target.trim())}. Titles, prefixes, and aliases are not accepted.`,
      );
    }
    const resolved = await resolveSession(this.ctx, target, {
      aliases: await loadAliases(this.ctx),
      ...(directory ? { directory } : {}),
    });
    if (resolved.id === sessionID) {
      throw new SessionCommsError("Cannot send a Session Comms message to the current session.");
    }
    return resolved;
  }

  private async queue(
    targetID: string,
    envelope: PeerEnvelope,
    kind: EnvelopeKind,
    requestID: string,
    senderID: string,
    messageID?: string,
    image?: string,
    resume?: true,
  ): Promise<string | undefined> {
    const result = await this.ctx.session.prompt({
      sessionID: targetID,
      ...(messageID === undefined ? {} : { id: messageID }),
      text: supportsPeerContext(this.ctx.app.version)
        ? formatPeerText(envelope)
        : formatEnvelope(envelope),
      ...(image === undefined ? {} : { files: [{ uri: image }] }),
      delivery: "queue",
      ...(resume === undefined ? {} : { resume }),
      metadata: {
        source: "opencode-session-comms",
        kind,
        requestID,
        senderSessionID: senderID,
        ...(image !== undefined && messageID !== undefined ? { inboxMessageID: messageID } : {}),
      },
    });
    return typeof result?.id === "string" ? result.id : undefined;
  }

  private settle(requestID: string, result: AskResult): boolean {
    const waiter = this.waiters.get(requestID);
    if (!waiter || waiter.settled) return false;
    waiter.settled = true;
    if (waiter.timer !== undefined) clearTimeout(waiter.timer);
    if (waiter.signal && waiter.onAbort) waiter.signal.removeEventListener("abort", waiter.onAbort);
    this.waiters.delete(requestID);
    waiter.resolve(result);
    return true;
  }

  private createWaiter(request: RequestRecord, signal: AbortSignal | undefined): Promise<AskResult> {
    if (signal?.aborted) {
      return Promise.resolve({ status: "aborted", request });
    }
    return new Promise<AskResult>((resolve) => {
      const waiter: Waiter = {
        requestID: request.id,
        settled: false,
        timer: undefined,
        resolve,
        owner: this.token,
        ...(signal ? { signal } : {}),
      };
      if (signal) {
        waiter.onAbort = () => {
          this.settle(request.id, { status: "aborted", request });
        };
        signal.addEventListener("abort", waiter.onAbort, { once: true });
      }
      this.waiters.set(request.id, waiter);
    });
  }

  private armWaiter(requestID: string, timeoutMs: number): void {
    const waiter = this.waiters.get(requestID);
    if (!waiter || waiter.settled || waiter.timer !== undefined) return;
    const request = this.requests.get(requestID);
    if (!request) return;
    waiter.timer = setTimeout(() => {
      this.settle(requestID, { status: "timeout", request, timeoutMs });
    }, timeoutMs);
  }

  private markReplied(request: RequestRecord, text: string): void {
    request.state = "replied";
    request.repliedAt = Date.now();
    request.replyPreview = preview(text);
  }

  private newRequest(
    kind: RequestKind,
    from: string,
    to: string,
    text: string,
    attachments: Attachment[],
  ): RequestRecord {
    return {
      id: newID("req"),
      kind,
      from,
      to,
      text,
      attachments,
      createdAt: Date.now(),
      state: "admitted",
      ...(kind === "ask" ? { messageID: newID("msg") } : {}),
      inFlight: true,
    };
  }

  private bodyEnvelope(
    kind: "message" | "ask",
    id: string,
    sender: SessionSummary,
    text: string,
    attachments: Attachment[],
    inboxMessageID?: string,
  ): PeerEnvelope {
    return {
      type: "session_comms",
      version: 1,
      kind,
      id,
      sender: senderOf(sender),
      body: text,
      ...(inboxMessageID === undefined ? {} : { inboxMessageID }),
      ...(attachments.length > 0 ? { attachments } : {}),
    };
  }

  private responseEnvelope(response: {
    kind: "reply" | "receipt" | "cancel-request";
    sender: SessionSummary;
    replyTo: string;
    body: string;
    note?: string;
    inboxMessageID?: string;
    attachments?: Attachment[];
  }): PeerEnvelope {
    return {
      type: "session_comms",
      version: 1,
      kind: response.kind,
      id: newID("msg"),
      replyTo: response.replyTo,
      sender: senderOf(response.sender),
      body: response.body,
      ...(response.note === undefined ? {} : { note: response.note }),
      ...(response.inboxMessageID === undefined
        ? {}
        : { inboxMessageID: response.inboxMessageID }),
      ...(response.attachments === undefined || response.attachments.length === 0
        ? {}
        : { attachments: response.attachments }),
    };
  }

  /** Deduplicate host retries by exact tool call identity, not by message content. */
  private async runInitialTool<T>(sessionID: string, targetID: string, origin: Origin, run: () => Promise<T>): Promise<T> {
    const source = origin.source;
    if (origin.via !== "tool" || !source || !source.messageID || !source.id) return run();
    const key = createHash("sha256").update(JSON.stringify([sessionID, source.messageID, source.id])).digest("hex");
    const release = this.coordination.claimToolInvocation(key, targetID);
    try {
      return await run();
    } finally {
      release();
    }
  }

  /** Reserve capacity before journaling or consuming an image authorization. */
  private async admit(admission: Admission): Promise<void> {
    const release = this.coordination.acquireAdmission(admission.targetID);
    try {
      await this.admitReserved(admission);
    } finally {
      release();
    }
  }

  /** Shared admission: durable intent, retention, queue, and unconfirmed-outcome reporting. */
  private async admitReserved(admission: Admission): Promise<void> {
    const { request, envelope, kind, targetID, senderID, label } = admission;
    await this.intent(request, "admission", label);
    this.retain(request);
    if (admission.consume) {
      try {
        await admission.consume();
      } catch (error) {
        await this.rejectKnownNotSent(request, label, error, true);
      }
    }
    const provenanceSource = admission.provenanceSource;
    if (admission.provenance !== undefined) {
      if (provenanceSource === undefined) {
        await this.rejectKnownNotSent(
          request,
          label,
          new SessionCommsError("The image source could not be resolved; the image was not sent."),
          true,
        );
      }
      // Record proof from the preflight identity first, so the final revalidation
      // is the last asynchronous step before the queue call.
      try {
        await this.registerReceivedImage(admission.provenance, provenanceSource!);
      } catch (error) {
        await this.rejectKnownNotSent(
          request,
          label,
          new SessionCommsError(
            `The received-image provenance could not be recorded: ${messageOf(error)}`,
          ),
          true,
        );
      }
    }
    let image: ImageSource | undefined;
    if (admission.resolveImage) {
      try {
        image = await admission.resolveImage();
      } catch (error) {
        await this.rejectKnownNotSent(request, label, error, true);
      }
    }
    if (admission.provenance !== undefined) {
      if (
        image === undefined ||
        image.mime !== provenanceSource!.mime ||
        image.digest !== provenanceSource!.digest
      ) {
        await this.rejectKnownNotSent(
          request,
          label,
          new SessionCommsError(
            "The image source changed after its provenance was recorded; the image was not sent.",
          ),
          true,
        );
      }
    }
    admission.onRetained?.();
    try {
      const admissionID = await this.queue(
        targetID,
        envelope,
        kind,
        request.id,
        senderID,
        request.messageID ?? admission.nativeMessageID,
        image?.dataUrl,
        true, // Wake the existing session without steering or replacing its active turn.
      );
      if (admissionID !== undefined) request.admissionID = admissionID;
    } catch (error) {
      const failure =
        image === undefined
          ? messageOf(error)
          : "Native image attachment admission failed; outcome unconfirmed.";
      request.state = "uncertain";
      request.uncertain = "admission";
      request.failure = failure;
      request.inFlight = false;
      request.pending = undefined;
      admission.onFailure?.();
      await this.tryWrite(request);
      await this.prune();
      await this.emit(request);
      throw new SessionCommsError(
        `${label} admission is unconfirmed: ${failure}. Do not resend automatically.`,
      );
    }
    request.inFlight = false;
  }

  /** Shared durable transition: intent, queue, and unconfirmed-outcome reporting. */
  private async deliver(request: RequestRecord, delivery: Delivery): Promise<void> {
    if (delivery.action !== "reply" && request.uncertain === "reply") {
      throw new SessionCommsError(
        `Request ${quote(request.id)} has an unresolved reply delivery; the ${delivery.action} notice was not sent. Do not resend automatically.`,
      );
    }
    if (request.uncertain !== undefined) {
      throw new SessionCommsError(`Request ${quote(request.id)} has an unresolved ${request.uncertain} delivery; the ${delivery.action} notice was not sent. Do not resend automatically.`);
    }
    await this.intent(request, delivery.action, delivery.intent);
    let image: ImageSource | undefined =
      delivery.image === undefined ? undefined : imageIdentity(delivery.image);
    const preflight: ImageIdentity | undefined =
      delivery.preflight ??
      (delivery.staged === undefined
        ? delivery.authorized === undefined
          ? image
          : { mime: delivery.authorized.mime, digest: delivery.authorized.digest }
        : { mime: delivery.staged.mime, digest: delivery.staged.digest });
    if (preflight !== undefined) {
      if (delivery.nativeMessageID === undefined) {
        await this.rejectKnownNotSent(
          request,
          delivery.subject,
          new SessionCommsError("The image reply has no native message ID; it was not sent."),
        );
      }
      // Record proof from the preflight identity first, so the final source check
      // is the last asynchronous step before the queue call.
      try {
        await this.registerReceivedImage(
          {
            messageID: delivery.nativeMessageID!,
            recipientID: delivery.recipientID,
            kind: "reply",
            requestID: request.id,
            senderID: delivery.senderID,
          },
          preflight,
        );
      } catch (error) {
        await this.rejectKnownNotSent(
          request,
          delivery.subject,
          new SessionCommsError(
            `The received-image provenance could not be recorded: ${messageOf(error)}`,
          ),
        );
      }
    }
    if (delivery.staged !== undefined || delivery.authorized !== undefined) {
      try {
        image =
          delivery.staged !== undefined
            ? identityOf(await this.verifyStagedImage(request, delivery.staged))
            : identityOf(await this.verifyAuthorizedImage(request, delivery.authorized!));
      } catch (error) {
        await this.rejectKnownNotSent(request, delivery.subject, error);
      }
    }
    if (delivery.received !== undefined) {
      if (delivery.anchor === undefined) {
        await this.rejectKnownNotSent(
          request,
          delivery.subject,
          new SessionCommsError("A received image reply requires the calling tool message."),
        );
      }
      try {
        image = identityOf(
          await this.verifyReceivedImage(delivery.received, request.to, delivery.anchor!),
        );
      } catch (error) {
        await this.rejectKnownNotSent(request, delivery.subject, error);
      }
    }
    if (delivery.signal?.aborted) {
      await this.rejectKnownNotSent(
        request,
        delivery.subject,
        new SessionCommsError("The image reply was aborted."),
      );
    }
    if (
      preflight !== undefined &&
      (image === undefined ||
        image.mime !== preflight.mime ||
        image.digest !== preflight.digest)
    ) {
      await this.rejectKnownNotSent(
        request,
        delivery.subject,
        new SessionCommsError(
          "The image source changed after its provenance was recorded; the image was not sent.",
        ),
      );
    }
    try {
      await this.queue(
        delivery.recipientID,
        delivery.envelope,
        delivery.kind,
        request.id,
        delivery.senderID,
        delivery.nativeMessageID,
        image?.dataUrl,
      );
    } catch (error) {
      const failure =
        image === undefined
          ? messageOf(error)
          : "Native image attachment admission failed; outcome unconfirmed.";
      request.state = "uncertain";
      request.uncertain = delivery.action;
      request.failure = failure;
      request.pending = undefined;
      await this.tryWrite(request);
      await this.prune();
      await this.emit(request);
      throw new SessionCommsError(
        `${delivery.subject} delivery is unconfirmed: ${failure}. Do not resend automatically.`,
      );
    }
  }

  /** Acknowledgment and cancellation share notice construction and delivery. */
  private async deliverNotice(notice: {
    sessionID: string;
    request: RequestRecord;
    action: "acknowledge" | "cancel";
    kind: "receipt" | "cancel-request";
    recipientID: string;
    note: string;
    body: string;
    subject: string;
    intent: string;
  }): Promise<void> {
    const sender = await senderSession(this.ctx, notice.sessionID);
    await this.deliver(notice.request, {
      action: notice.action,
      envelope: this.responseEnvelope({
        kind: notice.kind,
        sender,
        replyTo: notice.request.id,
        note: notice.note,
        body: notice.body,
      }),
      kind: notice.kind,
      recipientID: notice.recipientID,
      senderID: sender.id,
      intent: notice.intent,
      subject: notice.subject,
    });
  }

  /** Records the completed transition, then prunes and emits. */
  private async complete(
    request: RequestRecord,
    label: string,
    options: { armTimeoutMs?: number; onFailure?: () => void; pruneOnSuccess?: boolean } = {},
  ): Promise<void> {
    try {
      await this.confirm(request, label);
    } catch (error) {
      options.onFailure?.();
      await this.prune();
      throw error;
    }
    if (options.pruneOnSuccess !== false) await this.prune();
    if (options.armTimeoutMs !== undefined) this.armWaiter(request.id, options.armTimeoutMs);
    await this.emit(request);
  }

  private assertFollowup(request: RequestRecord): void {
    if (request.state === "failed") {
      throw new SessionCommsError(
        `Request ${quote(request.id)} was not delivered; no protocol follow-up was queued.`,
      );
    }
    if (request.uncertain === "admission" && request.admissionID === undefined) {
      throw new SessionCommsError(
        `Request ${quote(request.id)} has an unresolved admission; no protocol follow-up was queued.`,
      );
    }
  }

  private requestFor(replyTo: string, sessionID: string): RequestRecord {
    const request = this.requests.get(replyTo);
    if (!request) throw new SessionCommsError(`Unknown or expired request ${quote(replyTo)}.`);
    if (request.to !== sessionID) {
      throw new SessionCommsError(`Session ${quote(sessionID)} is not the target of request ${quote(request.id)}.`);
    }
    this.assertFollowup(request);
    return request;
  }

  /** Removes expired proposals from shared request records. */
  private pruneStagedImages(): void {
    const now = Date.now();
    for (const request of this.requests.values()) {
      if (request.stagedImage !== undefined && request.stagedImage.expiresAt <= now) {
        request.stagedImage = undefined;
      }
    }
  }

  /** RPC-only view of live proposals for this session's incoming requests. */
  stagedImagesFor(sessionID: string): StagedImage[] {
    this.pruneStagedImages();
    const staged: StagedImage[] = [];
    for (const request of this.requests.values()) {
      const proposal = request.stagedImage;
      if (!proposal) continue;
      if (proposal.sessionID !== sessionID || request.to !== sessionID) continue;
      if (request.uncertain !== undefined || request.replyInFlight) continue;
      if (request.state === "replied" || request.state === "failed" || request.state === "uncertain") {
        continue;
      }
      staged.push({
        requestId: proposal.requestId,
        token: proposal.token,
        messageID: proposal.messageID,
        imageIndex: proposal.imageIndex,
        mime: proposal.mime,
        ...(proposal.sourceText === undefined ? {} : { sourceText: proposal.sourceText }),
        ...(proposal.fileName === undefined ? {} : { fileName: proposal.fileName }),
      });
    }
    return staged;
  }

  /**
   * Records one image proposal from the current user message. Nothing is queued;
   * only the exact digest and descriptors leave this call, never bytes.
   */
  async stageReplyImage(
    input: {
      sessionID: string;
      replyTo: string;
      imageIndex: number;
      signal?: AbortSignal;
    },
    origin: Origin = {},
  ): Promise<{ request: RequestRecord }> {
    await this.init();
    if (input.signal?.aborted) {
      throw new SessionCommsError("Image reply staging was aborted before it started.");
    }
    const request = this.requestFor(input.replyTo, input.sessionID);
    if (request.state === "replied" || request.replyInFlight) {
      throw new SessionCommsError(`Duplicate reply for request ${quote(request.id)}.`);
    }
    if (request.uncertain === "reply") {
      throw new SessionCommsError(
        `Reply delivery for request ${quote(request.id)} is unconfirmed after an interruption. Do not resend automatically.`,
      );
    }
    const caller = await currentSession(this.ctx, input.sessionID);
    if (caller.time.archived) {
      throw new SessionCommsError(
        `Session ${quote(input.sessionID)} is archived; the image reply was not staged.`,
      );
    }
    const anchor = origin.source?.messageID;
    if (!anchor) {
      throw new SessionCommsError("Image reply staging requires the calling tool message.");
    }
    const messages = await this.ctx.session.context({ sessionID: input.sessionID });
    if (input.signal?.aborted) {
      throw new SessionCommsError("Image reply staging was aborted.");
    }
    const selected = selectStagedImage(messages, anchor, input.imageIndex);
    await this.assertPermission(
      input.sessionID,
      "session_comms.reply",
      request.from,
      origin,
    );
    if (this.disposed) {
      throw new SessionCommsError("Session Comms service is disposed; the image reply was not staged.");
    }
    if (input.signal?.aborted) {
      throw new SessionCommsError("Image reply staging was aborted before it was recorded.");
    }
    const current = this.requestFor(input.replyTo, input.sessionID);
    if (
      current !== request ||
      current.state === "replied" ||
      current.replyInFlight ||
      current.uncertain === "reply"
    ) {
      throw new SessionCommsError(
        `Request ${quote(request.id)} is no longer eligible for an image reply; it was not staged.`,
      );
    }
    request.stagedImage = {
      requestId: request.id,
      token: randomBytes(32).toString("base64url"),
      messageID: selected.messageID,
      imageIndex: selected.imageIndex,
      mime: selected.mime,
      sessionID: input.sessionID,
      digest: selected.digest,
      expiresAt: Date.now() + STAGED_IMAGE_TTL_MS,
      ...(selected.sourceText === undefined ? {} : { sourceText: selected.sourceText }),
      ...(selected.fileName === undefined ? {} : { fileName: selected.fileName }),
      owner: this.token,
    };
    this.pruneStagedImages();
    return { request };
  }

  /**
   * Reserves the one-shot token under the reply lock. The final source check
   * happens after the durable intent write, immediately before the queue call.
   */
  private reserveStagedImage(
    request: RequestRecord,
    token: string,
    sessionID: string,
    origin: Origin,
  ): StagedImageProposal {
    if (origin.via !== "rpc") {
      throw new SessionCommsError("A staged image can be sent only from the Reply dialog.");
    }
    const proposal = request.stagedImage;
    if (!proposal || !sameToken(proposal.token, token)) {
      throw new SessionCommsError(
        `The staged image for request ${quote(request.id)} is missing or was replaced. Restage it from the current user message.`,
      );
    }
    if (proposal.sessionID !== sessionID || request.to !== sessionID) {
      throw new SessionCommsError(
        `The staged image for request ${quote(request.id)} belongs to another session.`,
      );
    }
    if (Date.now() >= proposal.expiresAt) {
      request.stagedImage = undefined;
      throw new SessionCommsError(
        `The staged image for request ${quote(request.id)} expired. Restage it from the current user message.`,
      );
    }
    request.stagedImage = undefined;
    return proposal;
  }

  /** Re-fetches the active source and requires the exact approved bytes, expiry, and display descriptors. */
  private async verifyStagedImage(
    request: RequestRecord,
    proposal: StagedImageProposal,
  ): Promise<SelectedImage> {
    if (Date.now() >= proposal.expiresAt) {
      throw new SessionCommsError(
        `The staged image for request ${quote(request.id)} expired. Restage it from the current user message.`,
      );
    }
    const messages = await this.ctx.session.context({ sessionID: proposal.sessionID });
    if (Date.now() >= proposal.expiresAt) {
      throw new SessionCommsError(
        `The staged image for request ${quote(request.id)} expired. Restage it from the current user message.`,
      );
    }
    const selected = selectLatestUserImage(messages, proposal.messageID, proposal.imageIndex);
    if (
      selected.mime !== proposal.mime ||
      selected.digest !== proposal.digest ||
      selected.sourceText !== proposal.sourceText ||
      selected.fileName !== proposal.fileName
    ) {
      throw new SessionCommsError(
        `The staged image for request ${quote(request.id)} no longer matches the current user message or its approved display details. Restage it.`,
      );
    }
    return selected;
  }

  /** Re-fetches the structured ask and the marked source, then requires the exact approved bytes. */
  private async verifyAuthorizedImage(
    request: RequestRecord,
    authorized: AuthorizedImage,
  ): Promise<SelectedImage> {
    if (request.kind !== "ask" || request.requestImage !== true) {
      throw new SessionCommsError(
        `Request ${quote(request.id)} is no longer a structured image ask; the image was not sent.`,
      );
    }
    if (
      request.state === "replied" ||
      request.state === "cancel-requested" ||
      request.state === "failed" ||
      request.state === "uncertain" ||
      request.uncertain !== undefined
    ) {
      throw new SessionCommsError(
        `Request ${quote(request.id)} is no longer eligible for an image reply; the image was not sent.`,
      );
    }
    const messages = await this.ctx.session.context({ sessionID: request.to });
    if (!verifiedAskIn(messages, request)) {
      throw new SessionCommsError(
        `The structured image ask ${quote(request.id)} could not be verified in this session; the image was not sent.`,
      );
    }
    const selected = selectLatestSharedImage(
      messages,
      authorized.messageID,
      authorized.imageIndex,
      (message) => this.verifiedPeerAdmission(message, request.to),
    );
    if (
      selected.mime !== authorized.mime ||
      selected.digest !== authorized.digest ||
      selected.sourceText !== authorized.sourceText ||
      selected.fileName !== authorized.fileName
    ) {
      throw new SessionCommsError(
        `The shared image for request ${quote(request.id)} no longer matches the current user prompt; the image was not sent.`,
      );
    }
    return selected;
  }

  /**
   * Auto-delivers an image reply only for a structured ask whose exact message is
   * present, when the latest non-peer prompt marks that image as shareable.
   * Returns undefined so the caller can keep the manual staging fallback.
   */
  async replyAuthorizedImage(
    input: {
      sessionID: string;
      replyTo: string;
      imageIndex: number;
      signal?: AbortSignal;
    },
    origin: Origin = {},
  ): Promise<{ request: RequestRecord; delivered: "waiting-ask" | "queued" } | undefined> {
    await this.init();
    if (input.signal?.aborted) throw new SessionCommsError("Image reply was aborted.");
    const request = this.requests.get(input.replyTo);
    if (
      !request ||
      request.kind !== "ask" ||
      request.requestImage !== true ||
      request.to !== input.sessionID ||
      request.messageID === undefined
    ) {
      return undefined;
    }
    if (!this.openAsks(input.sessionID).some((open) => open.id === request.id)) return undefined;
    const anchor = origin.source?.messageID;
    if (!anchor) return undefined;
    const messages = await this.ctx.session.context({ sessionID: input.sessionID });
    if (input.signal?.aborted) throw new SessionCommsError("Image reply was aborted.");
    if (!verifiedAskIn(messages, request)) return undefined;
    const selected = selectSharedImageIfMarked(
      messages,
      anchor,
      input.imageIndex,
      (message) => this.verifiedPeerAdmission(message, input.sessionID),
    );
    if (!selected) return undefined;
    if (input.signal?.aborted) throw new SessionCommsError("Image reply was aborted.");
    return this.reply(
      {
        sessionID: input.sessionID,
        replyTo: input.replyTo,
        text: "",
        attachments: [],
        ...(input.signal === undefined ? {} : { signal: input.signal }),
      },
      origin,
      fingerprintOf(selected),
    );
  }

  async send(
    input: {
      sessionID: string;
      target: string;
      text: string;
      attachments: Attachment[];
      directory?: string;
    },
    origin: Origin = {},
  ): Promise<{ request: RequestRecord; target: SessionSummary }> {
    await this.init();
    const text = requiredText(input.text);
    const agentTool = origin.via === "tool";
    const target = await this.resolveTarget(input.sessionID, input.target, input.directory, agentTool);
    return this.runInitialTool(input.sessionID, target.id, origin, async () => {
      await this.assertPermission(input.sessionID, "session_comms.send", target.id, origin);
      const sender = await senderSession(this.ctx, input.sessionID);
      const request = this.newRequest("message", sender.id, target.id, text, input.attachments);
      const label = `Session Comms message ${request.id}`;
      await this.admit({
        request,
        envelope: this.bodyEnvelope("message", request.id, sender, text, input.attachments),
        kind: "message",
        targetID: target.id,
        senderID: sender.id,
        label,
      });
      await this.complete(request, label);
      return { request, target };
    });
  }

  /**
   * Sends one image either authorized by the current user prompt's exact first
   * line or by a verified Session Comms received-image handle. Both paths keep
   * the normal send permission and revalidate the bytes after the durable intent.
   */
  async sendImage(
    input: {
      sessionID: string;
      target: string;
      imageIndex?: number;
      receivedImage?: string;
      text?: string;
      directory?: string;
      signal?: AbortSignal;
    },
    origin: Origin = {},
  ): Promise<{ request: RequestRecord; target: SessionSummary }> {
    await this.init();
    if (input.signal?.aborted) throw new SessionCommsError("Image send was aborted.");
    const directIndex = input.imageIndex;
    const receivedImage = input.receivedImage;
    if ((directIndex === undefined) === (receivedImage === undefined)) {
      throw new SessionCommsError("Provide exactly one image source: imageIndex or receivedImage.");
    }
    const text = input.text?.trim() ?? "";
    if (text.length > MAX_TEXT_CHARS) {
      throw new SessionCommsError(`Message text must not exceed ${MAX_TEXT_CHARS} characters.`);
    }
    const target = await this.resolveTarget(input.sessionID, input.target, input.directory, true);
    const anchor = origin.source?.messageID;
    if (!anchor) {
      throw new SessionCommsError("An image send requires the calling tool message.");
    }
    const messages = await this.ctx.session.context({ sessionID: input.sessionID });
    if (input.signal?.aborted) throw new SessionCommsError("Image send was aborted.");
    const selected =
      receivedImage !== undefined
        ? await this.verifyReceivedImage(receivedImage, input.sessionID, anchor)
        : selectSendImage(messages, anchor, directIndex!, target.id);
    await this.assertPermission(input.sessionID, "session_comms.send", target.id, origin);
    const sender = await senderSession(this.ctx, input.sessionID);
    const requestID =
      directIndex === undefined
        ? newID("req")
        : `req_${directImageID(
            DIRECT_SEND_DOMAIN,
            input.sessionID,
            selected.messageID,
            directIndex,
            target.id,
          )}`;
    const nativeMessageID =
      directIndex === undefined
        ? newID("msg")
        : `msg_${directImageID(
            DIRECT_INBOX_DOMAIN,
            input.sessionID,
            selected.messageID,
            directIndex,
            target.id,
          )}`;
    if (this.requests.has(requestID)) {
      throw new SessionCommsError(
        "This image send authorization was already used or is still being processed. Send a fresh user message with a new directive.",
      );
    }
    const releaseAdmission = this.coordination.acquireAdmission(target.id);
    const request = this.newRequest("message", sender.id, target.id, text, []);
    request.id = requestID;
    request.owner = this.token;
    this.requests.set(requestID, request);
    const label = `Session Comms message ${request.id}`;
    try {
      await this.admitReserved({
        request,
        envelope: this.bodyEnvelope("message", request.id, sender, text, [], nativeMessageID),
        kind: "message",
        targetID: target.id,
        senderID: sender.id,
        label,
        nativeMessageID,
        provenance: {
          messageID: nativeMessageID,
          recipientID: target.id,
          kind: "message",
          requestID,
          senderID: sender.id,
        },
        provenanceSource: selected,
        ...(directIndex === undefined
          ? {}
          : { consume: () => this.consumeDirectAuthorization(requestID) }),
        resolveImage: async () => {
          if (input.signal?.aborted) throw new SessionCommsError("Image send was aborted.");
          const fresh = await this.ctx.session.context({ sessionID: input.sessionID });
          if (input.signal?.aborted) throw new SessionCommsError("Image send was aborted.");
          const latest =
            receivedImage !== undefined
              ? await this.verifyReceivedImage(receivedImage, input.sessionID, anchor)
              : selectLatestSendImage(fresh, selected.messageID, directIndex!, target.id);
          if (
            latest.mime !== selected.mime ||
            latest.digest !== selected.digest ||
            latest.sourceText !== selected.sourceText ||
            latest.fileName !== selected.fileName
          ) {
            throw new SessionCommsError(
              receivedImage !== undefined
                ? "The received image no longer matches the admitted source; the image was not sent."
                : "The authorized image no longer matches the current user prompt; the image was not sent.",
            );
          }
          return identityOf(latest);
        },
      });
    } catch (error) {
      if (request.state === "admitted" && request.pending === undefined && request.inFlight) {
        request.state = "failed";
        request.failure = messageOf(error);
        request.inFlight = false;
        await this.tryWrite(request);
        await this.prune();
        await this.emit(request);
      }
      throw error;
    } finally {
      releaseAdmission();
    }
    await this.complete(request, label);
    return { request, target };
  }

  async ask(
    input: {
      sessionID: string;
      target: string;
      text: string;
      attachments: Attachment[];
      directory?: string;
      timeoutMs?: number;
      requestImage?: boolean;
      signal?: AbortSignal;
    },
    origin: Origin = {},
  ): Promise<{ result: AskResult; target: SessionSummary }> {
    await this.init();
    const text = requiredText(input.text);
    const timeoutMs = input.timeoutMs ?? DEFAULT_ASK_TIMEOUT_MS;
    if (!Number.isInteger(timeoutMs) || timeoutMs < 1 || timeoutMs > MAX_ASK_TIMEOUT_MS) {
      throw new SessionCommsError(`timeoutMs must be an integer from 1 to ${MAX_ASK_TIMEOUT_MS}.`);
    }
    if (input.signal?.aborted) throw new SessionCommsError("Ask aborted before delivery.");
    const agentTool = origin.via === "tool";
    const target = await this.resolveTarget(input.sessionID, input.target, input.directory, agentTool);
    return this.runInitialTool(input.sessionID, target.id, origin, async () => {
      await this.assertPermission(input.sessionID, "session_comms.ask", target.id, origin);
      const sender = await senderSession(this.ctx, input.sessionID);
      // Reserve synchronously across service instances before the journal awaits.
      const releaseAsk = this.coordination.acquireAsk();
      try {
        const request = this.newRequest("ask", sender.id, target.id, text, input.attachments);
        if (input.requestImage === true) request.requestImage = true;
        const label = `Session Comms ask ${request.id}`;
        let resultPromise!: Promise<AskResult>;
        await this.admit({
          request,
          envelope: this.bodyEnvelope("ask", request.id, sender, text, input.attachments),
          kind: "ask",
          targetID: target.id,
          senderID: sender.id,
          label,
          onRetained: () => {
            resultPromise = this.createWaiter(request, input.signal);
          },
          onFailure: () => this.settle(request.id, { status: "aborted", request }),
        });
        if (this.disposed) return { result: await resultPromise, target };
        await this.complete(request, label, {
          armTimeoutMs: timeoutMs,
          onFailure: () => this.settle(request.id, { status: "aborted", request }),
        });
        const result = await resultPromise;
        return { result, target };
      } finally {
        releaseAsk();
      }
    });
  }

  async reply(
    input: {
      sessionID: string;
      replyTo: string;
      text: string;
      attachments: Attachment[];
      image?: string;
      stagedImageToken?: string;
      receivedImage?: string;
      signal?: AbortSignal;
    },
    origin: Origin = {},
    authorized?: AuthorizedImage,
  ): Promise<{ request: RequestRecord; delivered: "waiting-ask" | "queued" }> {
    await this.init();
    if (input.signal?.aborted) throw new SessionCommsError("Reply was aborted.");
    if (input.image !== undefined && input.stagedImageToken !== undefined) {
      throw new SessionCommsError("Use either image or stagedImageToken, not both.");
    }
    if (
      input.receivedImage !== undefined &&
      (input.image !== undefined || input.stagedImageToken !== undefined)
    ) {
      throw new SessionCommsError("Use one image source only.");
    }
    if (authorized !== undefined && (input.image !== undefined || input.stagedImageToken !== undefined)) {
      throw new SessionCommsError("Use one image source only.");
    }
    const directImage = parseReplyImage(input.image);
    const hasImage =
      directImage !== undefined ||
      input.stagedImageToken !== undefined ||
      input.receivedImage !== undefined ||
      authorized !== undefined;
    const text = replyText(input.text, hasImage);
    const request = this.requestFor(input.replyTo, input.sessionID);
    if (request.state === "replied" || request.replyInFlight) {
      throw new SessionCommsError(`Duplicate reply for request ${quote(request.id)}.`);
    }
    if (request.uncertain === "reply") {
      throw new SessionCommsError(
        `Reply delivery for request ${quote(request.id)} is unconfirmed after an interruption. Do not resend automatically.`,
      );
    }
    if (request.uncertain !== undefined) {
      throw new SessionCommsError(`Request ${quote(request.id)} has an unresolved ${request.uncertain} delivery; the reply was not sent. Do not resend automatically.`);
    }
    if (request.ackInFlight || request.cancelInFlight ||
        ((request.inFlight || request.pending !== undefined) && !(this.waiters.has(request.id) && !hasImage && request.pending === "admission"))) {
      throw new SessionCommsError(`Request ${quote(request.id)} has another protocol transition in progress; the ${hasImage ? "image reply" : "reply"} was not sent. Retry after it completes.`);
    }
    request.replyInFlight = true;
    request.imageReplyInFlight = hasImage;
    try {
      if (
        hasImage &&
        (request.pending !== undefined ||
          request.inFlight ||
          request.ackInFlight ||
          request.cancelInFlight)
      ) {
        throw new SessionCommsError(
          `Request ${quote(request.id)} has another protocol transition in progress; the image reply was not sent. Retry after it completes.`,
        );
      }
      await this.assertPermission(input.sessionID, "session_comms.reply", request.from, origin);
      if (input.signal?.aborted) throw new SessionCommsError("Reply was aborted.");
      let receivedSelected: SelectedImage | undefined;
      if (input.receivedImage !== undefined) {
        const anchor = origin.source?.messageID;
        if (!anchor) {
          throw new SessionCommsError("A received image reply requires the calling tool message.");
        }
        receivedSelected = await this.verifyReceivedImage(
          input.receivedImage,
          input.sessionID,
          anchor,
        );
      }
      const staged =
        input.stagedImageToken === undefined
          ? undefined
          : this.reserveStagedImage(request, input.stagedImageToken, input.sessionID, origin);
      const image =
        staged === undefined && authorized === undefined && input.receivedImage === undefined
          ? directImage
          : undefined;
      const preflight: ImageIdentity | undefined =
        staged !== undefined
          ? { mime: staged.mime, digest: staged.digest }
          : authorized !== undefined
            ? { mime: authorized.mime, digest: authorized.digest }
            : receivedSelected !== undefined
              ? { mime: receivedSelected.mime, digest: receivedSelected.digest }
              : image === undefined
                ? undefined
                : imageIdentity(image);
      const nativeMessageID = hasImage ? newID("msg") : undefined;
      const sender = await senderSession(this.ctx, input.sessionID);
      const envelope = this.responseEnvelope({
        kind: "reply",
        sender,
        replyTo: request.id,
        body: text,
        attachments: input.attachments,
        ...(nativeMessageID === undefined ? {} : { inboxMessageID: nativeMessageID }),
      });
      const label = `Reply for request ${request.id}`;
      const waiting = this.waiters.has(request.id);
      if (waiting && !hasImage) {
        this.markReplied(request, text);
        this.settle(request.id, { status: "replied", request, envelope });
        await this.complete(request, label, { pruneOnSuccess: false });
        return { request, delivered: "waiting-ask" };
      }
      // An image cannot be returned inline, so it is queued natively even while an ask waits.
      await this.deliver(request, {
        action: "reply",
        envelope,
        kind: "reply",
        recipientID: request.from,
        senderID: sender.id,
        intent: label,
        subject: `Reply ${request.id}`,
        ...(image === undefined ? {} : { image }),
        ...(staged === undefined ? {} : { staged }),
        ...(authorized === undefined ? {} : { authorized }),
        ...(input.receivedImage === undefined ? {} : { received: input.receivedImage }),
        ...(preflight === undefined ? {} : { preflight }),
        ...(origin.source?.messageID === undefined ? {} : { anchor: origin.source.messageID }),
        ...(nativeMessageID === undefined ? {} : { nativeMessageID }),
        ...(input.signal === undefined ? {} : { signal: input.signal }),
      });
      this.markReplied(request, text);
      if (waiting) {
        this.settle(request.id, { status: "replied", request, envelope, imageQueued: true });
        await this.complete(request, label, { pruneOnSuccess: false });
        return { request, delivered: "queued" };
      }
      await this.complete(request, label);
      return { request, delivered: "queued" };
    } finally {
      request.replyInFlight = false;
      request.imageReplyInFlight = false;
    }
  }

  async acknowledge(
    input: { sessionID: string; replyTo: string },
    origin: Origin = {},
  ): Promise<{ request: RequestRecord; duplicate: boolean }> {
    await this.init();
    const request = this.requestFor(input.replyTo, input.sessionID);
    if (request.acknowledgedAt !== undefined) {
      return { request, duplicate: true };
    }
    if (request.ackInFlight) {
      throw new SessionCommsError(`Acknowledgment already in progress for request ${quote(request.id)}.`);
    }
    if (request.uncertain === "acknowledge") {
      throw new SessionCommsError(
        `Acknowledgment for request ${quote(request.id)} is unconfirmed after an interruption. Do not resend automatically.`,
      );
    }
    if (request.imageReplyInFlight) {
      throw new SessionCommsError(
        `An image reply is being delivered for request ${quote(request.id)}; the acknowledgment was not sent. Retry after it completes.`,
      );
    }
    if (request.inFlight || request.pending !== undefined || request.replyInFlight || request.cancelInFlight) {
      throw new SessionCommsError(`Request ${quote(request.id)} has another protocol transition in progress; the acknowledgment was not sent. Retry after it completes.`);
    }
    request.ackInFlight = true;
    try {
      await this.assertPermission(input.sessionID, "session_comms.acknowledge", request.from, origin);
      const label = `Acknowledgment for request ${request.id}`;
      await this.deliverNotice({
        sessionID: input.sessionID,
        request,
        action: "acknowledge",
        kind: "receipt",
        recipientID: request.from,
        note: "acknowledged",
        body: "Peer acknowledged this Session Comms request. Queue admission is not processing; this receipt confirms observation only.",
        subject: `Acknowledgment ${request.id}`,
        intent: label,
      });
      request.acknowledgedAt = Date.now();
      if (request.state !== "replied" && request.state !== "cancel-requested") {
        request.state = "acknowledged";
      }
      await this.complete(request, label);
      return { request, duplicate: false };
    } finally {
      request.ackInFlight = false;
    }
  }

  async cancel(
    input: { sessionID: string; replyTo: string },
    origin: Origin = {},
  ): Promise<{
    request: RequestRecord;
    noticeDelivered: boolean;
    duplicate: boolean;
  }> {
    await this.init();
    const request = this.requests.get(input.replyTo);
    if (!request) throw new SessionCommsError(`Unknown or expired request ${quote(input.replyTo)}.`);
    if (request.from !== input.sessionID) {
      throw new SessionCommsError(`Only the requesting session can cancel request ${quote(request.id)}.`);
    }
    this.assertFollowup(request);
    if (request.cancelRequestedAt !== undefined) {
      return { request, noticeDelivered: true, duplicate: true };
    }
    if (request.state === "replied") {
      return { request, noticeDelivered: false, duplicate: false };
    }
    if (request.cancelInFlight) {
      throw new SessionCommsError(`Cancellation already in progress for request ${quote(request.id)}.`);
    }
    if (request.uncertain === "cancel") {
      throw new SessionCommsError(
        `Cancellation notice for request ${quote(request.id)} is unconfirmed after an interruption. Do not resend automatically.`,
      );
    }
    if (request.imageReplyInFlight) {
      throw new SessionCommsError(
        `An image reply is being delivered for request ${quote(request.id)}; the cancellation notice was not sent. Retry after it completes.`,
      );
    }
    if (request.inFlight || request.pending !== undefined || request.replyInFlight || request.ackInFlight) {
      throw new SessionCommsError(`Request ${quote(request.id)} has another protocol transition in progress; the cancellation notice was not sent. Retry after it completes.`);
    }
    request.cancelInFlight = true;
    try {
      await this.assertPermission(input.sessionID, "session_comms.cancel", request.to, origin);
      if (request.repliedAt !== undefined) {
        return { request, noticeDelivered: false, duplicate: false };
      }
      const label = `Cancellation notice for request ${request.id}`;
      await this.deliverNotice({
        sessionID: input.sessionID,
        request,
        action: "cancel",
        kind: "cancel-request",
        recipientID: request.to,
        note: "cancellation-requested",
        body: "Cancellation was requested for this Session Comms request. The SDK cannot retract admitted input; work may already be processed.",
        subject: `Cancellation notice ${request.id}`,
        intent: label,
      });
      request.cancelRequestedAt = Date.now();
      request.state = "cancel-requested";
      await this.complete(request, label);
      return { request, noticeDelivered: true, duplicate: false };
    } finally {
      request.cancelInFlight = false;
    }
  }

  async handover(
    input: {
      sessionID: string;
      target: string;
      summary: string;
      task?: string;
      attachments: Attachment[];
      directory?: string;
    },
    origin: Origin = {},
  ): Promise<{ request: RequestRecord; target: SessionSummary }> {
    await this.init();
    const summary = boundedText(input.summary, "Handover summary", MAX_SUMMARY_CHARS);
    const task =
      input.task === undefined ? undefined : boundedText(input.task, "Handover task", MAX_TASK_CHARS);
    const agentTool = origin.via === "tool";
    const target = await this.resolveTarget(input.sessionID, input.target, input.directory, agentTool);
    return this.runInitialTool(input.sessionID, target.id, origin, async () => {
      await this.assertPermission(input.sessionID, "session_comms.handover", target.id, origin);
      const sender = await senderSession(this.ctx, input.sessionID);
      const request = this.newRequest("handover", sender.id, target.id, summary, input.attachments);
      const label = `Session Comms handover ${request.id}`;
      await this.admit({
        request,
        envelope: {
          type: "session_comms",
          version: 1,
          kind: "handover",
          id: request.id,
          sender: senderOf(sender),
          summary,
          ...(task === undefined ? {} : { task }),
          ...(input.attachments.length > 0 ? { attachments: input.attachments } : {}),
        },
        kind: "handover",
        targetID: target.id,
        senderID: sender.id,
        label,
      });
      await this.complete(request, label);
      return { request, target };
    });
  }

  async name(
    input: { sessionID: string; alias?: string; clear?: boolean },
    origin: Origin = {},
  ): Promise<{ alias: string | null; title: string | null }> {
    return this.coordination.withNameMutex(() => this.nameLocked(input, origin));
  }

  private async nameLocked(
    input: { sessionID: string; alias?: string; clear?: boolean },
    origin: Origin,
  ): Promise<{ alias: string | null; title: string | null }> {
    const session = await currentSession(this.ctx, input.sessionID);
    const record = await readAliasRecord(this.ctx, input.sessionID);
    const legacy = await loadAliases(this.ctx);

    if (!input.clear && input.alias === undefined) {
      const legacyAlias = Object.entries(legacy).find(([, id]) => id === input.sessionID)?.[0];
      return { alias: record?.alias ?? legacyAlias ?? null, title: session.title ?? null };
    }

    await this.assertPermission(input.sessionID, "session_comms.name", input.sessionID, origin);

    if (input.clear) {
      if (!record) {
        const legacyAlias = Object.entries(legacy).find(([, id]) => id === input.sessionID)?.[0];
        throw new SessionCommsError(
          legacyAlias
            ? `This session has legacy alias ${quote(legacyAlias)} only. Set a native alias before clearing.`
            : "This session has no native alias to clear.",
        );
      }
      if (session.title === record.alias) {
        await this.ctx.session.update({
          sessionID: input.sessionID,
          title: record.previousTitle,
        });
      }
      await removeAliasRecord(this.ctx, input.sessionID);
      const updated = await currentSession(this.ctx, input.sessionID);
      return { alias: null, title: updated.title ?? null };
    }

    if (input.alias === undefined) {
      const legacyAlias = Object.entries(legacy).find(([, id]) => id === input.sessionID)?.[0];
      return { alias: record?.alias ?? legacyAlias ?? null, title: session.title ?? null };
    }

    const alias = input.alias.trim();
    if (!ALIAS_PATTERN.test(alias)) {
      throw new SessionCommsError(
        "Alias must be 1-64 letters, digits, dots, underscores, or hyphens, and start with a letter or digit.",
      );
    }
    if (FULL_SESSION_ID.test(alias)) {
      throw new SessionCommsError("Alias must not use a full session ID shape.");
    }
    const legacyOwner = Object.hasOwn(legacy, alias) ? legacy[alias] : undefined;
    if (legacyOwner && legacyOwner !== input.sessionID) {
      throw new SessionCommsError(`Alias ${quote(alias)} already belongs to ${quote(legacyOwner)}.`);
    }
    const sessions = await listSessions(this.ctx);
    const collision = sessions.find(
      (other) =>
        other.id !== input.sessionID && (other.id === alias || other.title === alias),
    );
    if (collision) {
      throw new SessionCommsError(`Alias ${quote(alias)} matches existing session ${quote(collision.id)}.`);
    }
    const previousTitle =
      record && session.title === record.alias ? record.previousTitle : (session.title ?? "");
    const nextRecord = {
      alias,
      previousTitle: previousTitle === alias ? "" : previousTitle,
    };
    try {
      await writeAliasRecord(this.ctx, input.sessionID, nextRecord);
      await this.ctx.session.update({ sessionID: input.sessionID, title: alias });
    } catch (error) {
      try {
        if (record) {
          await writeAliasRecord(this.ctx, input.sessionID, record);
        } else {
          await removeAliasRecord(this.ctx, input.sessionID);
        }
      } catch {
        // Keep the original title update error. The rollback record is retryable on clear.
      }
      throw error;
    }
    return { alias, title: alias };
  }
}
