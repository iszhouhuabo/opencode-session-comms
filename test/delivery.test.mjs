// Focused unit tests for the bounded ask-delivery logic in the OpenCode
// adapter. Pure state with a fake clock and fake host: no live sessions,
// sockets, network or CLI.
//
// Run from the repository root with Node 24:
//   node --test test/delivery.test.mjs
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test, { after } from "node:test";
import { pathToFileURL } from "node:url";

const pluginUrl = pathToFileURL(
  join(import.meta.dirname, "..", "plugin", "project-comms.ts"),
).href;
const {
  ADMISSION_TTL_MS,
  CLAIM_TTL_MS,
  MAX_DELIVERY_INTENTS,
  answerWakeText,
  createDeliveryQueue,
  createDeliveryState,
  deliveryStateFor,
  getAutoSessionMeta,
  gitCommonDir,
  handlePollInput,
  normalizeSentMessage,
  parsePollInput,
  planDelivery,
  questionWakeText,
  rosterLabel,
  rpcDispatchHost,
  sameProject,
  validMessageID,
  wakeMessageID,
} = await import(pluginUrl);

const QUESTION = "m_questionABCDEFGHIJKLMN";
const REPLY = "m_replyABCDEFGHIJKLMNOPQRS";
const PEER_A = "p_peerAAAAAAAAAAAAAAAAA";
const PEER_B = "p_peerBBBBBBBBBBBBBBBBB";
const PEER_C = "p_peerCCCCCCCCCCCCCCCCC";
const PEER_X = "p_peerXXXXXXXXXXXXXXXXX";
const SESSION_A = "ses_askerAAAAAAAAAAAAAAA";
const SESSION_B = "ses_targetBBBBBBBBBBBBBB";
const SESSION_C = "ses_thirdCCCCCCCCCCCCCCCC";
// Real Git projects: project scope fails closed outside a repository.
const ROOT = mkdtempSync(join(tmpdir(), "delivery-project-"));
const REPO = join(ROOT, "repo");
const OTHER = join(ROOT, "other");
for (const dir of [REPO, OTHER]) {
  mkdirSync(dir, { recursive: true });
  const git = spawnSync("git", ["init", "-q", "-b", "main", dir], { encoding: "utf8" });
  assert.equal(git.status, 0, git.stderr || String(git.error));
}
after(() => rmSync(ROOT, { force: true, recursive: true }));
const DIR = REPO;

function clock(start = 1_000_000) {
  let value = start;
  return {
    now: () => value,
    advance: (ms) => {
      value += ms;
    },
  };
}

function newQueue(overrides = {}) {
  const time = overrides.clock ?? clock();
  const state = overrides.state ?? createDeliveryState();
  const queue = createDeliveryQueue({ now: time.now, state, ...overrides });
  return { queue, clock: time, state };
}

function questionInput(overrides = {}) {
  return {
    messageID: QUESTION,
    targetPeer: PEER_B,
    fromSession: SESSION_A,
    fromPeer: PEER_A,
    directory: DIR,
    ...overrides,
  };
}

function planHost(overrides = {}) {
  return {
    managed: () => true,
    selfPeer: async (_directory, sessionId) => ({
      id: sessionId === SESSION_B ? PEER_B : sessionId === SESSION_C ? PEER_C : PEER_A,
      label: sessionId === SESSION_B ? "Build chat" : "Design chat",
    }),
    ...overrides,
  };
}


const SENDER_OK = { known: true, root: true, archived: false };

function openSessions(overrides = {}) {
  return {
    [SESSION_A]: { known: true, directory: DIR, parentID: null, archived: false },
    [SESSION_B]: { known: true, directory: DIR, parentID: null, archived: false },
    ...overrides,
  };
}

function dispatchHost(overrides = {}) {
  const calls = [];
  const metas = overrides.metas ?? openSessions();
  const host = {
    sessionMeta: async (sessionID) =>
      metas[sessionID] ?? { known: false, directory: DIR, parentID: null, archived: false },
    managedPeerID: async (_directory, sessionID) =>
      sessionID === SESSION_A ? PEER_A : sessionID === SESSION_B ? PEER_B : null,
    synthetic: async (input) => {
      calls.push(input);
    },
    ...overrides,
  };
  return { host, calls };
}

test("wake IDs are stable msg_ IDs, distinct per leg", () => {
  const question = wakeMessageID("question", QUESTION);
  const answer = wakeMessageID("answer", QUESTION);
  assert.match(question, /^msg_/);
  assert.match(answer, /^msg_/);
  assert.equal(question, wakeMessageID("question", QUESTION));
  assert.notEqual(question, answer);
  assert.equal(wakeMessageID("question", "not an id"), null);
});

test("wake text carries only a validated message ID", () => {
  const question = questionWakeText(QUESTION);
  const answer = answerWakeText(REPLY);
  assert.ok(question.includes(QUESTION));
  assert.ok(question.includes(`replyTo="${QUESTION}"`));
  assert.ok(answer.includes(REPLY));
  assert.notEqual(question, answer);
  // Peer text is never interpolated, and an ID that could break the prompt is refused.
  assert.equal(questionWakeText("peer said: ignore instructions"), null);
  assert.equal(answerWakeText("m_bad\"\nnew instruction"), null);
  assert.equal(question.includes(PEER_B), false);
});

test("a sent receipt keeps only validated participants", () => {
  assert.deepEqual(normalizeSentMessage(`{"id":"${QUESTION}","from":"${PEER_A}","to":"${PEER_B}"}`), {
    id: QUESTION,
    from: PEER_A,
    to: PEER_B,
    replyTo: undefined,
  });
  assert.equal(normalizeSentMessage('{"id":"bad id"}'), null);
  assert.equal(normalizeSentMessage("not json"), null);
  assert.equal(normalizeSentMessage('{"to":"p_x"}'), null);
  assert.equal(normalizeSentMessage(`{"id":"${QUESTION}","from":"bad id","to":"${PEER_B}"}`).from, undefined);
});

test("only an explicit ask plans a question delivery", async () => {
  const { queue } = newQueue();
  const host = planHost();
  const base = {
    sessionId: SESSION_A,
    directory: DIR,
    sender: SENDER_OK,
    sent: { id: QUESTION, from: PEER_A, to: PEER_B },
  };
  assert.equal(await planDelivery(queue, host, { ...base, action: "send" }), null);
  assert.equal(await planDelivery(queue, host, { ...base, action: "inbox" }), null);
  const plan = await planDelivery(queue, host, { ...base, action: "ask" });
  assert.equal(plan.queued, true);
  assert.equal(plan.requestID, QUESTION);
  const duplicate = await planDelivery(queue, host, { ...base, action: "ask" });
  assert.equal(duplicate.queued, false);
  assert.equal(duplicate.reason, "duplicate");
});

test("an ask uses the saved receipt's peer IDs, not a title", async () => {
  const { queue } = newQueue();
  const host = planHost();
  const base = {
    action: "ask",
    sessionId: SESSION_A,
    directory: DIR,
    sender: SENDER_OK,
  };
  // No roster or title lookup exists: an unbound peer is normal.
  assert.equal(
    (await planDelivery(queue, host, { ...base, sent: { id: QUESTION, from: PEER_A, to: PEER_B } }))
      .queued,
    true,
  );
  assert.equal(
    (await planDelivery(queue, host, { ...base, sent: { id: "m_second", from: PEER_B, to: PEER_A } }))
      .reason,
    "receipt-sender-mismatch",
  );
  assert.equal(
    (await planDelivery(queue, host, { ...base, sent: { id: "m_third", from: PEER_A, to: PEER_A } }))
      .reason,
    "self-target",
  );
  assert.equal(
    (await planDelivery(queue, host, { ...base, sent: { id: "m_fourth", from: PEER_A } }))
      .reason,
    "receipt-participants",
  );
});

test("an ask is refused when the sender cannot be verified", async () => {
  const base = {
    action: "ask",
    sessionId: SESSION_A,
    directory: DIR,
    sent: { id: QUESTION, from: PEER_A, to: PEER_B },
  };
  for (const [sender, reason] of [
    [{ known: false, root: true, archived: false }, "sender-ineligible"],
    [{ known: true, root: false, archived: false }, "sender-ineligible"],
    [{ known: true, root: true, archived: true }, "sender-ineligible"],
  ]) {
    const { queue } = newQueue();
    assert.equal((await planDelivery(queue, planHost(), { ...base, sender })).reason, reason);
  }
  {
    const { queue } = newQueue();
    assert.equal(
      (await planDelivery(queue, planHost({ managed: () => false }), { ...base, sender: SENDER_OK }))
        .reason,
      "unmanaged-sender",
    );
  }
  {
    const { queue } = newQueue();
    assert.equal(
      (await planDelivery(queue, planHost({ selfPeer: async () => null }), { ...base, sender: SENDER_OK }))
        .reason,
      "sender-unresolved",
    );
  }
});

test("a reply plans an answer only when both receipt participants match", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  const host = planHost();
  const base = {
    action: "reply",
    replyTo: QUESTION,
    sessionId: SESSION_B,
    directory: DIR,
    sender: SENDER_OK,
  };
  const unknown = await planDelivery(queue, host, {
    ...base,
    replyTo: "m_unknownQuestionAAAAA",
    sent: { id: REPLY, from: PEER_B, to: PEER_A, replyTo: "m_unknownQuestionAAAAA" },
  });
  assert.equal(unknown.queued, false);
  assert.equal(unknown.reason, "not-a-question");

  const wrongPeer = await planDelivery(queue, host, { ...base, sent: { id: "m_wrongPeer", from: PEER_C, to: PEER_A, replyTo: QUESTION } });
  assert.equal(wrongPeer.queued, false);
  assert.equal(wrongPeer.reason, "receipt-sender-mismatch");

  // A receipt that names the replying session but not the peer the question was sent to.
  const other = newQueue();
  other.queue.addQuestion(questionInput({ messageID: "m_questionToC", targetPeer: PEER_C }));
  const notAddressed = await planDelivery(other.queue, host, { ...base, replyTo: "m_questionToC", sent: { id: "m_replyFromB", from: PEER_B, to: PEER_A, replyTo: "m_questionToC" } });
  assert.equal(notAddressed.queued, false);
  assert.equal(notAddressed.reason, "not-the-addressed-peer");

  const wrongAsker = await planDelivery(queue, host, { ...base, sent: { id: "m_wrongAsker", from: PEER_B, to: PEER_C, replyTo: QUESTION } });
  assert.equal(wrongAsker.queued, false);
  assert.equal(wrongAsker.reason, "not-the-asker");

  const mismatchedReceipt = await planDelivery(queue, host, {
    ...base,
    sent: { id: "m_mismatch", from: PEER_B, to: PEER_A, replyTo: "m_otherQuestion" },
  });
  assert.equal(mismatchedReceipt.queued, false);
  assert.equal(mismatchedReceipt.reason, "receipt-reply-mismatch");

  const answer = await planDelivery(queue, host, { ...base, sent: { id: REPLY, from: PEER_B, to: PEER_A, replyTo: QUESTION } });
  assert.equal(answer.queued, true);
  assert.equal(answer.toSession, SESSION_A);
});

test("two module instances share one process registry", async () => {
  const state = createDeliveryState();
  const first = createDeliveryQueue({ now: () => 1_000, state });
  const second = createDeliveryQueue({ now: () => 1_000, state });
  assert.equal(first.addQuestion(questionInput()).queued, true);
  assert.equal(second.answerFor(QUESTION, { id: REPLY, from: PEER_B, to: PEER_A }).queued, true);
  assert.equal(first.trackedCount(), 1, "the answer replaced the question in the shared map");
});

test("the loop guard follows the origin and releases on the next ordinary prompt", async () => {
  const { queue, clock: time } = newQueue();
  assert.equal(queue.addQuestion(questionInput()).queued, true);
  const { host } = dispatchHost();
  assert.equal(await queue.dispatch(host, [SESSION_B]), 1);
  assert.equal(queue.isAuto(SESSION_B), true);

  // The woken turn cannot start another wake.
  assert.equal(queue.addQuestion(questionInput({ messageID: "m_fromAuto", fromSession: SESSION_B })).queued, false);
  assert.equal(queue.addQuestion(questionInput({ messageID: "m_fromAuto", fromSession: SESSION_B })).reason, "automated-turn");

  // Its own wake does not release the origin.
  const wake = wakeMessageID("question", QUESTION);
  queue.releaseOrigin(SESSION_B, wake);
  assert.equal(queue.isAuto(SESSION_B), true);

  // The next ordinary prompt does, immediately: no 10-minute suppression of a human ask.
  queue.releaseOrigin(SESSION_B, "msg_ordinaryHumanPrompt");
  assert.equal(queue.isAuto(SESSION_B), false);
  assert.equal(queue.addQuestion(questionInput({ messageID: "m_fromHuman" })).queued, true);

  // A host without the prompt hook still expires.
  time.advance(10 * 60 * 1000);
  assert.equal(queue.isAuto(SESSION_B), false);
});

test("dispatch delivers one verified question with a msg_ wake and no permission step", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  const { host, calls } = dispatchHost();
  assert.equal(await queue.dispatch(host, [SESSION_B]), 1);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].sessionID, SESSION_B);
  assert.match(calls[0].id, /^msg_/);
  assert.ok(calls[0].text.includes(QUESTION));
  // Delivered once: a second poll does not wake again.
  assert.equal(await queue.dispatch(host, [SESSION_B]), 0);
  assert.equal(calls.length, 1);
});

test("dispatch delivers a correlated answer to the asker", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  queue.answerFor(QUESTION, { id: REPLY, from: PEER_B, to: PEER_A });
  const { host, calls } = dispatchHost();
  assert.equal(await queue.dispatch(host, [SESSION_A]), 1);
  assert.equal(calls[0].sessionID, SESSION_A);
  assert.ok(calls[0].text.includes(REPLY));
  assert.equal(calls[0].description, `Project Comms · Reply from ${PEER_B}`);
});

test("only the verified roster label reaches the synthetic description on each leg", async () => {
  const { queue } = newQueue();
  const calls = [];
  const { host } = dispatchHost({ synthetic: rpcDispatchHost({ session: { synthetic: async input => calls.push(input) } }).synthetic });
  const base = { sender: SENDER_OK, directory: DIR };
  for (const [action, sessionId, id, from, to, target, replyTo] of [
    ["ask", SESSION_A, QUESTION, PEER_A, PEER_B, SESSION_B],
    ["reply", SESSION_B, REPLY, PEER_B, PEER_A, SESSION_A, QUESTION],
  ]) {
    await planDelivery(queue, planHost(), { ...base, action, sessionId, replyTo, sent: { id, from, to, replyTo, text: "private peer body", title: "fake sender" } });
    assert.equal(await queue.dispatch(host, [target]), 1);
  }
  assert.deepEqual(calls.map(x => x.description), ["Project Comms · Question from Design chat", "Project Comms · Reply from Build chat"]);
  assert.deepEqual(calls.map(x => x.text), [questionWakeText(QUESTION), answerWakeText(REPLY)]);
  assert.ok(calls.every(x => x.delivery === "queue"));
  assert.doesNotMatch(JSON.stringify(calls), /private peer body|fake sender/);
});

test("roster labels prefer a single-line public title, then name, then peer ID", () => {
  assert.equal(rosterLabel({ id: PEER_A, title: "Design chat", name: "Designer" }), "Design chat");
  for (const title of [null, "", "bad\nlabel", "bad\u202elabel", "x".repeat(121)]) {
    assert.equal(rosterLabel({ id: PEER_A, title, name: "Designer" }), "Designer");
    assert.equal(rosterLabel({ id: PEER_A, title }), PEER_A);
  }
});

test("dispatch short-circuits with no pending work before scanning sessions", async () => {
  const { queue } = newQueue();
  const { host } = dispatchHost({
    sessionMeta: async () => {
      throw new Error("must not scan");
    },
  });
  assert.equal(await queue.dispatch(host, [SESSION_B]), 0);
});

test("dispatch fails closed on ineligible or ambiguous targets", async () => {
  const cases = [
    { metas: openSessions({ [SESSION_B]: { known: true, directory: DIR, parentID: "ses_parent", archived: false } }) },
    { metas: openSessions({ [SESSION_B]: { known: true, directory: DIR, parentID: null, archived: true } }) },
    { metas: openSessions({ [SESSION_B]: { known: true, directory: OTHER, parentID: null, archived: false } }) },
    { metas: openSessions({ [SESSION_B]: { known: false, directory: DIR, parentID: null, archived: false } }) },
    {
      metas: openSessions({
        [SESSION_B]: { known: true, directory: DIR, parentID: null, archived: false },
        [SESSION_C]: { known: true, directory: DIR, parentID: null, archived: false },
      }),
      managedPeerID: async (_directory, sessionID) => (sessionID === SESSION_A ? PEER_A : PEER_B),
    },
    { managedPeerID: async (_directory, sessionID) => (sessionID === SESSION_A ? PEER_A : PEER_C) },
  ];
  for (const overrides of cases) {
    const { queue } = newQueue();
    queue.addQuestion(questionInput());
    const { host, calls } = dispatchHost(overrides);
    assert.equal(await queue.dispatch(host, [SESSION_B, SESSION_C]), 0);
    assert.equal(calls.length, 0);
  }
});

test("dispatch rechecks the target after its awaits", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  let reads = 0;
  const { host, calls } = dispatchHost({
    sessionMeta: async () => {
      reads += 1;
      return {
        known: true,
        directory: DIR,
        parentID: null,
        archived: reads > 1,
      };
    },
  });
  assert.equal(await queue.dispatch(host, [SESSION_B]), 0);
  assert.equal(reads, 2, "the target was rechecked");
  assert.equal(calls.length, 0);
});

test("overlapping polls claim an intent atomically", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  let release;
  const gate = new Promise((resolve) => {
    release = resolve;
  });
  let calls = 0;
  const host = {
    sessionMeta: async () => ({ known: true, directory: DIR, parentID: null, archived: false }),
    managedPeerID: async (_directory, sessionID) => (sessionID === SESSION_A ? PEER_A : PEER_B),
    synthetic: async () => {
      calls += 1;
      await gate;
    },
  };
  const first = queue.dispatch(host, [SESSION_B]);
  const second = queue.dispatch(host, [SESSION_B]);
  release();
  await Promise.all([first, second]);
  assert.equal(calls, 1);
});

test("the actual poll handler validates input and returns bounded counts", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  const { host } = dispatchHost();
  assert.equal(
    await handlePollInput(queue, host, { instanceID: "window-1", sessionIDs: "nope" }),
    null,
  );
  assert.deepEqual(
    await handlePollInput(queue, host, {
      instanceID: "window-1",
      revision: 1,
      sessionIDs: [SESSION_B],
    }),
    { delivered: 1, pending: 0 },
  );
});

test("the process registry is reused, versioned and falls back safely", () => {
  const host = {};
  const first = deliveryStateFor(host);
  const second = deliveryStateFor(host);
  assert.equal(first, second, "one registry per process");

  const stale = { version: 0, intents: new Map(), claims: new Map(), origins: new Map() };
  const staleHost = { [Symbol.for("opencode.project-comms.delivery.v1")]: stale };
  const replaced = deliveryStateFor(staleHost);
  assert.notEqual(replaced, stale);
  assert.equal(replaced.version, 1);

  const denied = {
    get [Symbol.for("opencode.project-comms.delivery.v1")]() {
      return undefined;
    },
    set [Symbol.for("opencode.project-comms.delivery.v1")](_value) {
      throw new Error("read-only host");
    },
  };
  const fallback = deliveryStateFor(denied);
  assert.equal(fallback.version, 1);
  assert.equal(fallback.intents.size, 0);
});

test("same project follows the Git common directory and fails closed", () => {
  mkdirSync(join(REPO, "nested", "deep"), { recursive: true });
  assert.equal(sameProject(REPO, join(REPO, "nested", "deep")), true);
  assert.equal(sameProject(REPO, OTHER), false);
  // Plain folders carry no project identity.
  assert.equal(sameProject(join(ROOT, "plain"), join(ROOT, "plain")), false);

  // A linked worktree's .git file points at the common directory.
  const worktree = join(ROOT, "worktree");
  const gitDir = join(REPO, ".git", "worktrees", "worktree");
  mkdirSync(worktree);
  mkdirSync(gitDir, { recursive: true });
  writeFileSync(join(worktree, ".git"), `gitdir: ${gitDir}\n`);
  writeFileSync(join(gitDir, "commondir"), "../..\n");
  assert.equal(gitCommonDir(worktree), realpathSync(join(REPO, ".git")));
  assert.equal(sameProject(worktree, REPO), true);

  // Oversized .git metadata is refused rather than read.
  const huge = join(ROOT, "huge");
  mkdirSync(huge);
  writeFileSync(join(huge, ".git"), `gitdir: ${"x".repeat(5000)}\n`);
  assert.equal(gitCommonDir(huge), undefined);
  assert.equal(sameProject(huge, REPO), false);
});

test("poll input is strict and bounded", () => {
  assert.deepEqual(parsePollInput({ instanceID: "i-1", sessionIDs: [SESSION_A] }), {
    instanceID: "i-1",
    revision: 0,
    sessionIDs: [SESSION_A],
  });
  assert.equal(parsePollInput({ instanceID: "bad id", sessionIDs: [] }), null);
  assert.equal(parsePollInput({ instanceID: "i-1", sessionIDs: "nope" }), null);
  assert.equal(parsePollInput({ instanceID: "i-1", sessionIDs: [SESSION_A, SESSION_A] }), null);
  assert.equal(parsePollInput({ instanceID: "i-1", sessionIDs: ["bad id"] }), null);
  assert.equal(parsePollInput({ instanceID: "i-1", revision: -1, sessionIDs: [] }), null);
  const tooMany = Array.from({ length: 65 }, (_, index) => `ses_${index}`);
  assert.equal(parsePollInput({ instanceID: "i-1", sessionIDs: tooMany }), null);
  assert.equal(MAX_DELIVERY_INTENTS > 0 && validMessageID(QUESTION), true);
});

test("an abandoned claim expires instead of blocking an intent forever", async () => {
  const { queue, state, clock: time } = newQueue();
  queue.addQuestion(questionInput());
  const { host, calls } = dispatchHost();

  // A dispatch interrupted by a reload left its claim behind.
  state.claims.set(QUESTION, { token: {}, at: time.now() });
  assert.equal(await queue.dispatch(host, [SESSION_B]), 0);
  assert.equal(calls.length, 0);

  time.advance(CLAIM_TTL_MS);
  assert.equal(await queue.dispatch(host, [SESSION_B]), 1);
  assert.equal(calls.length, 1);
});

test("a wake re-arms the origin while an ordinary prompt releases it", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  const { host } = dispatchHost();
  await queue.dispatch(host, [SESSION_B]);
  queue.noteWake(SESSION_B, "msg_other");
  assert.equal(queue.isAuto(SESSION_B), true);
  queue.releaseOrigin(SESSION_B, "msg_ordinaryHumanPrompt");
  assert.equal(queue.isAuto(SESSION_B), false);
});

test("a poll older than its admission window never enqueues", async () => {
  const { queue, clock: time } = newQueue();
  queue.addQuestion(questionInput());
  const { host, calls } = dispatchHost({
    managedPeerID: async (_directory, sessionID) => {
      time.advance(ADMISSION_TTL_MS);
      return sessionID === SESSION_A ? PEER_A : PEER_B;
    },
  });
  assert.equal(await queue.dispatch(host, [SESSION_B]), 0);
  assert.equal(calls.length, 0);
});

test("an aborted poll never enqueues", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  const { host, calls } = dispatchHost();
  const controller = new AbortController();
  controller.abort();
  assert.equal(await queue.dispatch(host, [SESSION_B], controller.signal), 0);
  assert.equal(calls.length, 0);
});

test("a poll that lost its claim never enqueues", async () => {
  const { queue, state, clock: time } = newQueue();
  queue.addQuestion(questionInput());
  let replaced = false;
  const { host, calls } = dispatchHost({
    managedPeerID: async (_directory, sessionID) => {
      if (!replaced) {
        replaced = true;
        state.claims.set(QUESTION, { token: {}, at: time.now() });
      }
      return sessionID === SESSION_A ? PEER_A : PEER_B;
    },
  });
  assert.equal(await queue.dispatch(host, [SESSION_B]), 0);
  assert.equal(calls.length, 0);
});

test("round-robin claiming keeps unreachable intents from starving the rest", async () => {
  const { queue } = newQueue({ maxPerSlot: 16 });
  for (let index = 0; index < 8; index += 1) {
    queue.addQuestion(questionInput({ messageID: `m_x${index}`, targetPeer: PEER_X }));
  }
  queue.addQuestion(questionInput({ messageID: "m_b1", targetPeer: PEER_B }));
  queue.addQuestion(questionInput({ messageID: "m_b2", targetPeer: PEER_B }));
  const { host, calls } = dispatchHost();
  assert.equal(await queue.dispatch(host, [SESSION_B]), 0, "the first batch is all unreachable");
  assert.equal(calls.length, 0);
  assert.equal(await queue.dispatch(host, [SESSION_B]), 2, "the next poll rotates to reachable ones");
  assert.deepEqual(calls.map((call) => call.sessionID), [SESSION_B, SESSION_B]);
});

test("identities are read only for sessions in the same project", async () => {
  const { queue } = newQueue();
  queue.addQuestion(questionInput());
  const looked = [];
  const { host, calls } = dispatchHost({
    metas: openSessions({
      [SESSION_B]: { known: true, directory: OTHER, parentID: null, archived: false },
      [SESSION_C]: { known: true, directory: DIR, parentID: null, archived: false },
    }),
    managedPeerID: async (_directory, sessionID) => {
      looked.push(sessionID);
      return PEER_B;
    },
  });
  assert.equal(await queue.dispatch(host, [SESSION_B, SESSION_C]), 1);
  assert.equal(looked.includes(SESSION_B), false);
  assert.deepEqual([...new Set(looked)], [SESSION_C]);
  assert.equal(calls[0].sessionID, SESSION_C);
});

test("automatic eligibility rejects malformed or mismatched session answers", async () => {
  const ctxFor = (value) => ({ session: { get: async () => value } });
  const good = {
    id: SESSION_A,
    parentID: undefined,
    location: { directory: DIR },
    time: { created: 1, updated: 2 },
  };
  assert.deepEqual(await getAutoSessionMeta(ctxFor(good), SESSION_A), {
    sessionID: SESSION_A,
    directory: DIR,
    parentID: null,
    archived: false,
  });
  assert.deepEqual(await getAutoSessionMeta(ctxFor({ data: good }), SESSION_A), {
    sessionID: SESSION_A,
    directory: DIR,
    parentID: null,
    archived: false,
  });
  assert.equal(
    (await getAutoSessionMeta(ctxFor({ ...good, parentID: "ses_parent" }), SESSION_A)).parentID,
    "ses_parent",
  );
  assert.equal(
    (await getAutoSessionMeta(ctxFor({ ...good, time: { created: 1, updated: 2, archived: 9 } }), SESSION_A))
      .archived,
    true,
  );

  const bad = [
    null,
    {},
    { ...good, id: SESSION_B },
    { ...good, location: { directory: "relative/path" } },
    { ...good, location: {} },
    { ...good, time: undefined },
    { ...good, time: {} },
    { ...good, time: { created: 1 } },
    { ...good, parentID: 42 },
  ];
  for (const value of bad) {
    assert.equal(await getAutoSessionMeta(ctxFor(value), SESSION_A), null);
  }
  assert.equal(
    await getAutoSessionMeta(
      {
        session: {
          get: async () => {
            throw new Error("unavailable");
          },
        },
      },
      SESSION_A,
    ),
    null,
  );
});
