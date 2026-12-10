// Focused unit tests for the Rune window poll: bounded local-only snapshots,
// rechecked endpoint, location-scoped RPC route and fail-closed response handling. The
// host is faked; no window, server or network is involved.
//
// Run from the repository root with Node 24:
//   node --test test/rune-poll.test.mjs
import assert from "node:assert/strict";
import { join } from "node:path";
import test from "node:test";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);
const poll = require(join(import.meta.dirname, "..", "rune", "project-comms", "poll.js"));

function harness(overrides = {}) {
  const calls = [];
  const state = poll.create({
    instanceID: "window-1",
    sessions: () => [
      { id: "ses_b", serverId: "local", directory: "/work/b" },
      { id: "ses_a", serverId: "local", directory: "/work/a" },
      { id: "ses_remote", serverId: "ssh:other", directory: "/remote" },
      { id: "ses_a", serverId: "local", directory: "/work/a" },
    ],
    serverKey: () => "local",
    serverIsLocal: () => true,
    routedDirectory: () => null,
    encodeUri: (text) => encodeURIComponent(text),
    now: () => 1_000,
    request: (path, body) => {
      calls.push({ path, body });
      return { ok: true, json: { output: { delivered: 1, pending: 0 } } };
    },
    ...overrides,
  });
  return { state, calls };
}

test("snapshot keeps only this window's local sessions, sorted, unique and bounded", async () => {
  const list = [
    { id: "ses_b", serverId: "local" },
    { id: "ses_a", serverId: "local" },
    { id: "ses_remote", serverId: "ssh:other" },
    { id: "ses_a", serverId: "local" },
    { id: "bad id", serverId: "local" },
  ];
  assert.deepEqual(poll.snapshot(list), ["ses_a", "ses_b"]);
  assert.deepEqual(poll.snapshot([]), []);
  assert.deepEqual(poll.snapshot(undefined), []);
  const many = Array.from({ length: 100 }, (_, index) => ({ id: `ses_${String(index).padStart(3, "0")}`, serverId: "local" }));
  assert.equal(poll.snapshot(many).length, poll.MAX_SESSIONS);
});

test("a poll posts the bounded batch to the location-scoped route", async () => {
  const { state, calls } = harness();
  await poll.tick(state);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, `${poll.ROUTE}?location%5Bdirectory%5D=%2Fwork%2Fa`);
  assert.deepEqual(calls[0].body, {
    input: { instanceID: "window-1", revision: 1, sessionIDs: ["ses_a", "ses_b"] },
  });
});

test("the routed session's directory scopes the poll when present", async () => {
  const { state, calls } = harness({ routedDirectory: () => "/routed dir" });
  await poll.tick(state);
  assert.equal(calls[0].path, `${poll.ROUTE}?location%5Bdirectory%5D=%2Frouted%20dir`);
});

test("an encoding failure sends nothing rather than a default-location poll", async () => {
  const { state, calls } = harness({
    encodeUri: () => {
      throw new Error("no encoder");
    },
  });
  await poll.tick(state);
  assert.equal(calls.length, 0);
  assert.equal(state.sentKey, null);
});

test("nothing is sent unless the window is attached to the local server", async () => {
  for (const override of [{ serverKey: () => "ssh:other" }, { serverIsLocal: () => false }]) {
    const { state, calls } = harness(override);
    await poll.tick(state);
    assert.equal(calls.length, 0);
  }
});

test("the endpoint is rechecked immediately before dispatch", async () => {
  let checks = 0;
  const { state, calls } = harness({
    serverKey: () => {
      checks += 1;
      return checks === 1 ? "local" : "ssh:other";
    },
  });
  await poll.tick(state);
  assert.equal(calls.length, 0, "a server change between checks must cancel the poll");
  assert.equal(state.sentKey, null);
});

test("an unchanged open set is not repolled until heartbeat or pending work", async () => {
  let now = 1_000;
  const { state, calls } = harness({ now: () => now });
  await poll.tick(state);
  assert.equal(calls.length, 1);
  now += 1;
  await poll.tick(state);
  assert.equal(calls.length, 1, "same set, heartbeat not due");
  state.pending = 1;
  await poll.tick(state);
  assert.equal(calls.length, 2, "pending delivery keeps polling");
  state.pending = 0;
  now += poll.HEARTBEAT_MS;
  await poll.tick(state);
  assert.equal(calls.length, 3, "heartbeat repolls");
});

test("a failed or malformed answer is never taken as delivery", async () => {
  const bad = [
    { ok: false, json: { output: { delivered: 1, pending: 0 } } },
    { ok: true, json: null },
    { ok: true, json: { output: { delivered: -1, pending: 0 } } },
    { ok: true, json: { output: { delivered: 1 } } },
    { ok: true, json: { output: { delivered: 0, pending: "many" } } },
    { ok: true, json: { data: { delivered: 0, pending: 0 } } },
  ];
  for (const response of bad) {
    const { state } = harness({
      request: () => response,
    });
    await poll.tick(state);
    assert.equal(state.sentKey, null);
  }
});

test("a data-wrapped output is accepted", async () => {
  const { state } = harness({
    request: () => ({ ok: true, json: { data: { output: { delivered: 2, pending: 3 } } } }),
  });
  await poll.tick(state);
  assert.equal(state.pending, 3);
});

test("a thrown request keeps the durable mail and retries", async () => {
  let calls = 0;
  const { state } = harness({
    request: () => {
      calls += 1;
      throw new Error("offline");
    },
  });
  await poll.tick(state);
  await poll.tick(state);
  assert.equal(calls, 2);
  assert.equal(state.sentKey, null);
});
