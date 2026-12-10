// IPC acceptance tests for the Rust project-comms server.
//
// Every operation goes through a real, separate CLI process talking to a real
// `project-comms serve` over its Unix socket. State lives in a throwaway
// XDG_STATE_HOME and the Git repositories are synthetic. No network, no live
// sessions, no in-process calls into the implementation.
//
// Socket and lock names are implementation details: tests discover them from
// the private state directory by suffix and by set difference instead of
// assuming a fixed name.
//
// Run inside the isolated harness (see check-ipc-isolated.sh):
//   PROJECT_COMMS_BIN=/path/to/project-comms node --test test/ipc.test.mjs
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import {
  chmodSync,
  existsSync,
  linkSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import net from "node:net";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import test from "node:test";

const bin = process.env.PROJECT_COMMS_BIN;
if (!bin) {
  throw new Error("PROJECT_COMMS_BIN must point at the project-comms binary");
}

const DB_NAME = "comms-v2.db";
const MAX_REQUEST_BYTES = 128 * 1024;
const MAX_TEXT_BYTES = 16 * 1024;
// Match the CLI's capability format without enrolling a peer for readiness checks.
const PROBE = JSON.stringify({ version: 1, op: "peers", token: randomBytes(32).toString("base64url") });

function run(command, args, env, options = {}) {
  const result = spawnSync(command, args, { env, encoding: "utf8", timeout: 20_000, ...options });
  assert.equal(
    result.status,
    0,
    `\`${command} ${args.join(" ")}\` failed: ${result.stderr || result.error}`,
  );
  return result;
}

const sleep = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));

async function waitFor(predicate, timeout = 10_000, interval = 25) {
  const deadline = Date.now() + timeout;
  for (;;) {
    if (predicate()) return true;
    if (Date.now() >= deadline) return false;
    await sleep(interval);
  }
}

function encodeFrame(payload, length) {
  const body = Buffer.isBuffer(payload) ? payload : Buffer.from(payload ?? "");
  const header = Buffer.alloc(4);
  header.writeUInt32BE(length ?? body.length);
  return Buffer.concat([header, body]);
}

// One raw framed exchange on the Unix socket: used to probe protocol and
// resource bounds that the CLI never produces.
function rawExchange(socketPath, payload, { length, timeout = 5_000 } = {}) {
  return new Promise((resolve) => {
    const chunks = [];
    let settled = false;
    const socket = net.createConnection(socketPath);
    const timer = setTimeout(() => finish({ timedOut: true }), timeout);
    function finish(extra = {}) {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      resolve({ data: Buffer.concat(chunks), ...extra });
    }
    socket.on("connect", () => socket.write(encodeFrame(payload, length)));
    socket.on("data", (chunk) => chunks.push(chunk));
    socket.on("close", () => finish());
    socket.on("error", (error) => finish({ error: error.code }));
  });
}

function decodeReply(result) {
  assert.ok(result.data.length >= 4, `no framed reply: ${JSON.stringify(result)}`);
  const length = result.data.readUInt32BE(0);
  assert.ok(result.data.length >= 4 + length, "truncated framed reply");
  return JSON.parse(result.data.subarray(4, 4 + length).toString("utf8"));
}

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), "p-"));
  const home = join(root, "h");
  // Short state path: a hashed socket name plus sockaddr_un's 108-byte limit.
  const state = join(root, "s");
  mkdirSync(home, { mode: 0o700 });
  mkdirSync(state, { mode: 0o700 });

  const env = {
    PATH: process.env.PATH,
    HOME: home,
    XDG_STATE_HOME: state,
    TMPDIR: root,
    LANG: "C",
  };

  const servers = [];
  t.after(async () => {
    for (const server of servers) await server.stop();
    rmSync(root, { force: true, recursive: true });
  });

  const repo = join(root, "repo");
  const linked = join(root, "linked");
  const clone = join(root, "clone");
  run("git", ["init", "-q", "-b", "main", repo], env);
  run(
    "git",
    [
      "-C",
      repo,
      "-c",
      "user.name=Test",
      "-c",
      "user.email=test@example.invalid",
      "commit",
      "-q",
      "--allow-empty",
      "-m",
      "Initial",
    ],
    env,
  );
  run("git", ["-C", repo, "worktree", "add", "-q", "-b", "linked", linked], env);
  run("git", ["clone", "-q", repo, clone], env);

  const stateDir = (stateHome = state) => join(stateHome, "project-comms");

  // Map of socket/lock entry name -> stat signature. Names are opaque; only
  // the suffix and the set difference are contractual.
  const entries = (suffix, stateHome = state) => {
    const directory = stateDir(stateHome);
    const found = new Map();
    if (!existsSync(directory)) return found;
    for (const name of readdirSync(directory)) {
      if (!name.endsWith(suffix)) continue;
      const metadata = lstatSync(join(directory, name));
      found.set(name, `${metadata.ino}:${metadata.mtimeMs}`);
    }
    return found;
  };
  const socketEntries = (stateHome = state) => entries(".sock", stateHome);
  const lockEntries = (stateHome = state) => entries(".lock", stateHome);
  const onlySocket = (stateHome = state) => {
    const names = [...socketEntries(stateHome).keys()];
    assert.equal(names.length, 1, `expected one socket, found ${names.join(", ") || "none"}`);
    return join(stateDir(stateHome), names[0]);
  };

  let tokenCount = 0;
  const writeToken = (contents, { mode = 0o600, dir = root } = {}) => {
    const path = join(dir, `token-${++tokenCount}`);
    writeFileSync(path, contents, { mode });
    chmodSync(path, mode);
    return path;
  };

  const mergedEnv = (extraEnv) => ({ ...env, ...extraEnv });

  const call = (cwd, args, { tokenFile, input, extraEnv, timeout } = {}) => {
    const merged = mergedEnv(extraEnv);
    if (tokenFile !== undefined) merged.PROJECT_COMMS_TOKEN_FILE = tokenFile;
    return spawnSync(bin, args, {
      cwd,
      env: merged,
      input,
      encoding: "utf8",
      timeout: timeout ?? 20_000,
    });
  };

  const callAsync = (cwd, args, { tokenFile, input, extraEnv } = {}) =>
    new Promise((resolve) => {
      const merged = mergedEnv(extraEnv);
      if (tokenFile !== undefined) merged.PROJECT_COMMS_TOKEN_FILE = tokenFile;
      const child = spawn(bin, args, { cwd, env: merged, stdio: ["pipe", "pipe", "pipe"] });
      let stdout = "";
      let stderr = "";
      child.stdout.setEncoding("utf8").on("data", (chunk) => (stdout += chunk));
      child.stderr.setEncoding("utf8").on("data", (chunk) => (stderr += chunk));
      child.on("error", (error) => resolve({ status: null, stdout, stderr: String(error) }));
      child.on("close", (status) => resolve({ status, stdout, stderr }));
      child.stdin.end(input ?? "");
    });

  const ok = (result) => {
    assert.equal(result.status, 0, result.stderr || String(result.error));
    return result.stdout.trim();
  };

  const denied = (result, pattern) => {
    assert.notEqual(result.status, 0, `expected a rejection, but it succeeded: ${result.stdout}`);
    if (pattern) assert.match(result.stderr, pattern);
    return result.stderr;
  };

  const startServer = ({ cwd = repo, stateHome = state, extraEnv } = {}) => {
    const before = socketEntries(stateHome);
    const child = spawn(bin, ["serve"], {
      cwd,
      env: mergedEnv({ XDG_STATE_HOME: stateHome, ...extraEnv }),
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.setEncoding("utf8").on("data", (chunk) => (stdout += chunk));
    child.stderr.setEncoding("utf8").on("data", (chunk) => (stderr += chunk));
    const exited = new Promise((resolve) =>
      child.once("exit", (code, signal) => resolve({ code, signal })),
    );
    const server = {
      child,
      stateHome,
      socket: null,
      stdout: () => stdout,
      stderr: () => stderr,
      exited,
      // Ready means a *new or replaced* socket answers a framed probe, so a
      // stale socket or another project's live socket is never mistaken for it.
      async ready() {
        const deadline = Date.now() + 10_000;
        while (Date.now() < deadline) {
          if (child.exitCode !== null || child.signalCode !== null) break;
          const current = socketEntries(stateHome);
          const candidates = [...current.keys()].filter(
            (name) => current.get(name) !== before.get(name),
          );
          for (const name of candidates) {
            const path = join(stateDir(stateHome), name);
            const probe = await rawExchange(path, PROBE, { timeout: 750 });
            if (probe.data.length > 0) {
              server.socket = path;
              return server;
            }
          }
          await sleep(50);
        }
        assert.equal(child.exitCode, null, `server exited early: ${stderr}`);
        assert.fail(`server did not become ready; stderr: ${stderr}`);
      },
      async waitForExit(timeout = 10_000) {
        let timer;
        const expired = new Promise((resolve) => {
          timer = setTimeout(() => resolve(null), timeout);
        });
        try {
          return await Promise.race([exited, expired]);
        } finally {
          clearTimeout(timer);
        }
      },
      async stop() {
        if (child.exitCode === null && child.signalCode === null) {
          child.kill("SIGKILL");
          await exited;
        }
      },
    };
    servers.push(server);
    return server;
  };

  const expectServerFailure = async (options, pattern) => {
    const server = startServer(options);
    const exit = await server.waitForExit();
    assert.ok(exit, `server did not exit; stderr: ${server.stderr()}`);
    assert.notEqual(exit.code, 0, `server unexpectedly succeeded: ${server.stderr()}`);
    assert.match(server.stderr(), pattern);
    return server;
  };

  const ipcJoin = (name, { cwd = repo, stateHome = state, extraEnv } = {}) => {
    const result = call(cwd, ["ipc", "join", name], {
      extraEnv: { XDG_STATE_HOME: stateHome, ...extraEnv },
    });
    const token = ok(result);
    return { token, file: writeToken(token) };
  };

  // Direct CLI enrollment; retained for compatibility and used here to create
  // a capability for a project without starting its IPC server.
  const directJoin = (cwd, name, { stateHome = state } = {}) => {
    const result = call(cwd, ["join", "--name", name], { extraEnv: { XDG_STATE_HOME: stateHome } });
    const token = ok(result);
    return { token, file: writeToken(token) };
  };

  const peers = (tokenFile, { cwd = repo, stateHome = state, extraEnv } = {}) =>
    JSON.parse(
      ok(call(cwd, ["ipc", "peers"], { tokenFile, extraEnv: { XDG_STATE_HOME: stateHome, ...extraEnv } })),
    );

  const inbox = (tokenFile, { after, cwd = repo, stateHome = state, extraEnv } = {}) => {
    const args = ["ipc", "inbox", ...(after ? [after] : [])];
    const output = ok(
      call(cwd, args, { tokenFile, extraEnv: { XDG_STATE_HOME: stateHome, ...extraEnv } }),
    );
    return output ? output.split("\n").map((line) => JSON.parse(line)) : [];
  };

  const send = (tokenFile, peer, text, { cwd = repo, extraEnv } = {}) =>
    JSON.parse(ok(call(cwd, ["ipc", "send", peer], { tokenFile, input: text, extraEnv })));

  const reply = (tokenFile, message, text, { cwd = repo, extraEnv } = {}) =>
    JSON.parse(ok(call(cwd, ["ipc", "reply", message], { tokenFile, input: text, extraEnv })));

  return {
    root,
    home,
    state,
    env,
    repo,
    linked,
    clone,
    stateDir,
    entries,
    socketEntries,
    lockEntries,
    onlySocket,
    writeToken,
    call,
    callAsync,
    ok,
    denied,
    startServer,
    expectServerFailure,
    ipcJoin,
    directJoin,
    peers,
    inbox,
    send,
    reply,
  };
}

function peerEntry(peers, name) {
  const peer = peers.find((candidate) => candidate.name === name);
  assert.ok(peer, `peer ${name} not found in ${peers.map((p) => p.name).join(", ")}`);
  return peer;
}

test("separate processes discover peers, send, read and reply through the IPC server", async (t) => {
  const f = fixture(t);
  await f.startServer().ready();

  const alice = f.ipcJoin("Alice");
  const bob = f.ipcJoin("Bob");

  const roster = f.peers(alice.file);
  const alicePeer = peerEntry(roster, "Alice");
  const bobPeer = peerEntry(roster, "Bob");
  assert.equal(roster.length, 2);
  assert.equal(alicePeer.self, true);
  assert.equal(bobPeer.self, false);
  assert.equal(bobPeer.activity, null);
  assert.ok(Number.isInteger(bobPeer.lastSeenAt));

  const message = f.send(alice.file, bobPeer.id, "hello from Alice\nsecond line");
  assert.equal(message.from, alicePeer.id);
  assert.equal(message.to, bobPeer.id);
  assert.equal(message.text, "hello from Alice\nsecond line");
  assert.equal(message.replyTo, null);
  assert.equal(typeof message.id, "string");

  assert.deepEqual(f.inbox(bob.file), [message]);
  assert.deepEqual(f.inbox(alice.file), []);
  assert.deepEqual(f.inbox(bob.file, { after: message.id }), []);

  // Two client processes at once: the server serializes them, both complete.
  const [first, second] = await Promise.all([
    f.callAsync(f.repo, ["ipc", "send", bobPeer.id], { tokenFile: alice.file, input: "concurrent A" }),
    f.callAsync(f.repo, ["ipc", "send", alicePeer.id], { tokenFile: bob.file, input: "concurrent B" }),
  ]);
  const sentA = JSON.parse(f.ok(first));
  const sentB = JSON.parse(f.ok(second));
  assert.equal(sentA.text, "concurrent A");
  assert.equal(sentB.text, "concurrent B");
  assert.deepEqual(f.inbox(bob.file, { after: message.id }), [sentA]);
  assert.deepEqual(f.inbox(alice.file), [sentB]);

  const answer = f.reply(bob.file, message.id, "reply from Bob");
  assert.equal(answer.replyTo, message.id);
  assert.equal(answer.from, bobPeer.id);
  assert.equal(answer.to, alicePeer.id);
  assert.deepEqual(f.inbox(alice.file, { after: sentB.id }), [answer]);

  // A linked worktree is the same project and sees the same inbox.
  assert.deepEqual(f.inbox(bob.file, { cwd: f.linked }), [message, sentA]);

  // One existing store only: database, its sidecars, one socket and one lock.
  const directory = f.stateDir();
  const listed = readdirSync(directory).sort();
  assert.equal(listed.filter((name) => name.endsWith(".db")).length, 1);
  assert.ok(listed.includes(DB_NAME));
  assert.equal(listed.filter((name) => name.endsWith(".sock")).length, 1);
  assert.equal(listed.filter((name) => name.endsWith(".lock")).length, 1);
  for (const name of listed) {
    assert.match(name, /^(comms-v2\.db(-wal|-shm|-journal)?|.+(\.sock|\.lock))$/);
  }
});

test("linked worktrees share a project while independent clones and foreign capabilities are denied", async (t) => {
  const f = fixture(t);
  await f.startServer({ cwd: f.repo }).ready();

  const alice = f.ipcJoin("Alice", { cwd: f.repo });
  const bob = f.ipcJoin("Bob", { cwd: f.linked });
  const roster = f.peers(alice.file);
  const bobPeer = peerEntry(roster, "Bob");
  const message = f.send(alice.file, bobPeer.id, "shared through the worktree");
  assert.deepEqual(f.inbox(bob.file, { cwd: f.linked }), [message]);
  assert.deepEqual(f.inbox(bob.file, { cwd: f.repo }), [message]);

  // An independent clone is a different Git project. Enrolled in the same
  // state directory, its capability is refused by the repo server.
  const clone = f.directJoin(f.clone, "Clone");
  f.denied(f.call(f.repo, ["ipc", "peers"], { tokenFile: clone.file }), /different Git project/);
  f.denied(
    f.call(f.repo, ["ipc", "send", bobPeer.id], { tokenFile: clone.file, input: "cross project" }),
    /different Git project/,
  );
  f.denied(
    f.call(f.clone, ["ipc", "inbox"], { tokenFile: alice.file }),
    /server is not running/,
  );

  // A separate state directory is a separate store: capabilities do not cross.
  const otherState = join(f.root, "state-other");
  mkdirSync(otherState, { mode: 0o700 });
  await f.startServer({ cwd: f.clone, stateHome: otherState }).ready();
  const outsider = f.ipcJoin("Outsider", { cwd: f.clone, stateHome: otherState });
  f.denied(f.call(f.repo, ["ipc", "peers"], { tokenFile: outsider.file }), /invalid session token/);
  f.denied(
    f.call(f.clone, ["ipc", "peers"], { tokenFile: alice.file, extraEnv: { XDG_STATE_HOME: otherState } }),
    /invalid session token/,
  );
  assert.deepEqual(f.inbox(outsider.file, { cwd: f.clone, stateHome: otherState }), []);
});

test("simultaneous servers in one state root are isolated per project", async (t) => {
  const f = fixture(t);
  const repoServer = await f.startServer({ cwd: f.repo }).ready();

  // Without its own server the clone cannot auto-connect to the original
  // project's server or enroll itself there.
  const repoOne = f.ipcJoin("Repo One", { cwd: f.repo });
  const repoNamesBefore = f.peers(repoOne.file, { cwd: f.repo }).map((peer) => peer.name).sort();
  f.denied(f.call(f.clone, ["ipc", "join", "Clone"]), /server is not running/);
  assert.deepEqual(
    f.peers(repoOne.file, { cwd: f.repo }).map((peer) => peer.name).sort(),
    repoNamesBefore,
    "the refused clone join must not enroll a peer in the original project",
  );

  // A clone in the same XDG state root must get its own server, socket and
  // lock: starting it must not be refused by the repo server's singleton.
  const before = new Set(f.socketEntries().keys());
  const cloneServer = await f.startServer({ cwd: f.clone }).ready();
  const after = new Set(f.socketEntries().keys());
  assert.equal(after.size, before.size + 1, "a second project needs its own socket");
  assert.deepEqual([...after].filter((name) => !before.has(name)), [basename(cloneServer.socket)]);
  assert.ok(after.has(basename(repoServer.socket)), "the first socket must remain");
  assert.equal(f.lockEntries().size, 2, "each project owns its own lock");

  const cloneOne = f.ipcJoin("Clone One", { cwd: f.clone });
  const cloneTwo = f.ipcJoin("Clone Two", { cwd: f.clone });

  assert.deepEqual(
    f.peers(cloneOne.file, { cwd: f.clone }).map((peer) => peer.name).sort(),
    ["Clone One", "Clone Two"],
  );
  assert.ok(!f.peers(repoOne.file, { cwd: f.repo }).some((peer) => peer.name.startsWith("Clone")));

  // Capabilities do not cross between the two projects sharing the store.
  f.denied(f.call(f.repo, ["ipc", "peers"], { tokenFile: cloneOne.file }), /different Git project/);
  f.denied(f.call(f.clone, ["ipc", "peers"], { tokenFile: repoOne.file }), /different Git project/);

  // ... and neither do messages.
  const cloneTwoPeer = peerEntry(f.peers(cloneOne.file, { cwd: f.clone }), "Clone Two");
  f.send(cloneOne.file, cloneTwoPeer.id, "clone-only message", { cwd: f.clone });
  assert.deepEqual(f.inbox(cloneTwo.file, { cwd: f.clone }).map((m) => m.text), ["clone-only message"]);
  assert.deepEqual(f.inbox(repoOne.file, { cwd: f.repo }), []);
  const clonePeerInRepo = f.peers(repoOne.file, { cwd: f.repo }).find((peer) => peer.name === "Clone One");
  assert.equal(clonePeerInRepo, undefined);
  f.denied(
    f.call(f.repo, ["ipc", "send", cloneTwoPeer.id], { tokenFile: repoOne.file, input: "cross project" }),
    /peer not found in this project/,
  );
});

test("missing, malformed and foreign token files are rejected without delivery", async (t) => {
  const f = fixture(t);
  await f.startServer().ready();
  const alice = f.ipcJoin("Alice");
  const bob = f.ipcJoin("Bob");
  const bobPeer = peerEntry(f.peers(alice.file), "Bob");
  const message = f.send(alice.file, bobPeer.id, "only message");

  f.denied(f.call(f.repo, ["ipc", "inbox"]), /PROJECT_COMMS_TOKEN_FILE is not set/);
  f.denied(
    f.call(f.repo, ["ipc", "inbox"], { tokenFile: join(f.root, "does-not-exist") }),
    /token file not found/,
  );
  f.denied(
    f.call(f.repo, ["ipc", "inbox"], { tokenFile: f.writeToken(alice.token, { mode: 0o644 }) }),
    /permissions are too open/,
  );

  const symlink = join(f.root, "token-symlink");
  symlinkSync(alice.file, symlink);
  f.denied(f.call(f.repo, ["ipc", "inbox"], { tokenFile: symlink }), /cannot open token file/);

  const hardLink = join(f.root, "token-hardlink");
  linkSync(alice.file, hardLink);
  f.denied(f.call(f.repo, ["ipc", "inbox"], { tokenFile: hardLink }), /multiple hard links/);

  f.denied(f.call(f.repo, ["ipc", "inbox"], { tokenFile: f.writeToken("") }), /exactly one capability/);
  f.denied(
    f.call(f.repo, ["ipc", "inbox"], { tokenFile: f.writeToken(`${alice.token}\n${alice.token}\n`) }),
    /exactly one capability/,
  );
  f.denied(
    f.call(f.repo, ["ipc", "inbox"], { tokenFile: f.writeToken(Buffer.from([0xff, 0xfe])) }),
    /not valid UTF-8/,
  );
  f.denied(f.call(f.repo, ["ipc", "inbox"], { tokenFile: f.writeToken("x".repeat(4097)) }), /too large/);
  f.denied(f.call(f.repo, ["ipc", "inbox"], { tokenFile: f.writeToken("short") }), /invalid session token/);
  f.denied(
    f.call(f.repo, ["ipc", "inbox"], { tokenFile: f.writeToken("x".repeat(300)) }),
    /invalid session token/,
  );
  f.denied(
    f.call(f.repo, ["ipc", "inbox"], { tokenFile: f.writeToken("y".repeat(64)) }),
    /invalid session token/,
  );

  // Nothing above delivered or mutated anything: Bob still sees exactly one.
  assert.deepEqual(f.inbox(bob.file), [message]);
});

test("withdrawn capabilities stop working and spoofed or foreign inbox access is denied", async (t) => {
  const f = fixture(t);
  await f.startServer().ready();
  const alice = f.ipcJoin("Alice");
  const bob = f.ipcJoin("Bob");
  const carol = f.ipcJoin("Carol");
  const roster = f.peers(alice.file);
  const alicePeer = peerEntry(roster, "Alice");
  const bobPeer = peerEntry(roster, "Bob");
  const message = f.send(alice.file, bobPeer.id, "for Bob only");

  // Another session cannot read or reply to Bob's mail.
  f.denied(f.call(f.repo, ["ipc", "inbox", message.id], { tokenFile: carol.file }), /cursor is not a message received/);
  f.denied(f.call(f.repo, ["ipc", "reply", message.id], { tokenFile: carol.file, input: "hijack" }), /reply target is not a message received/);
  f.denied(f.call(f.repo, ["ipc", "inbox", message.id], { tokenFile: alice.file }), /cursor is not a message received/);

  assert.equal(f.ok(f.call(f.repo, ["ipc", "withdraw"], { tokenFile: bob.file })), '{"withdrawn":true}');
  f.denied(f.call(f.repo, ["ipc", "peers"], { tokenFile: bob.file }), /withdrawn/);
  f.denied(f.call(f.repo, ["ipc", "inbox"], { tokenFile: bob.file }), /withdrawn/);
  f.denied(f.call(f.repo, ["ipc", "send", alicePeer.id], { tokenFile: bob.file, input: "after withdrawal" }), /withdrawn/);
  assert.ok(!f.peers(alice.file).some((peer) => peer.name === "Bob"));
  f.denied(f.call(f.repo, ["ipc", "send", bobPeer.id], { tokenFile: alice.file, input: "to a withdrawn peer" }), /peer has withdrawn/);

  // A raw request cannot smuggle a sender field or a forged reply target.
  const socket = f.onlySocket();
  const spoofed = decodeReply(
    await rawExchange(
      socket,
      JSON.stringify({
        version: 1,
        op: "send",
        token: carol.token,
        peer: bobPeer.id,
        text: "spoofed",
        from: alicePeer.id,
      }),
    ),
  );
  assert.equal(spoofed.ok, false);
  assert.equal(spoofed.error, "invalid request");

  const forged = decodeReply(
    await rawExchange(
      socket,
      JSON.stringify({
        version: 1,
        op: "send",
        token: carol.token,
        peer: alicePeer.id,
        text: "forged reply",
        reply_to: message.id,
      }),
    ),
  );
  assert.equal(forged.ok, false);
  assert.match(forged.error, /reply must target a message received from the selected peer/);
});

test("singleton ownership, stale socket recovery and restart persistence", async (t) => {
  const f = fixture(t);
  const first = await f.startServer().ready();
  const alice = f.ipcJoin("Alice");
  const bob = f.ipcJoin("Bob");
  const bobPeer = peerEntry(f.peers(alice.file), "Bob");
  const message = f.send(alice.file, bobPeer.id, "survives restart");

  // The same project cannot get a second owner for the same state directory.
  const second = await f.startServer();
  const secondExit = await second.waitForExit();
  assert.ok(secondExit, "a second server did not exit");
  assert.notEqual(secondExit.code, 0);
  assert.match(second.stderr(), /another project-comms server is already running/);

  await first.stop();
  assert.ok(existsSync(first.socket), "the socket should remain stale after the owner dies");

  const restarted = await f.startServer().ready();
  assert.equal(basename(restarted.socket), basename(first.socket), "socket name is stable per project");
  assert.deepEqual(f.inbox(bob.file), [message], "no duplicate or lost delivery after restart");
  assert.deepEqual(f.peers(bob.file).map((peer) => peer.name).sort(), ["Alice", "Bob"]);
  f.send(bob.file, peerEntry(f.peers(bob.file), "Alice").id, "after restart");
  assert.equal(f.inbox(alice.file).length, 1);
  assert.equal(f.lockEntries().size, 1);
  await restarted.stop();
});

test("socket, state directory and token modes are enforced", async (t) => {
  const f = fixture(t);
  const server = await f.startServer().ready();
  const directory = f.stateDir();
  assert.equal(statSync(directory).mode & 0o777, 0o700);
  assert.equal(statSync(server.socket).mode & 0o777, 0o600);
  const [lock] = [...f.lockEntries().keys()];
  assert.equal(statSync(join(directory, lock)).mode & 0o777, 0o600);
  assert.equal(statSync(join(directory, DB_NAME)).mode & 0o777, 0o600);

  await server.stop();

  // A stale socket with group/other access is refused, not replaced.
  chmodSync(server.socket, 0o666);
  await f.expectServerFailure({}, /permissions are (too open|not 0600)/);
  chmodSync(server.socket, 0o600);

  // A planted non-socket at the socket path is refused.
  rmSync(server.socket);
  writeFileSync(server.socket, "");
  await f.expectServerFailure({}, /exists and is not a socket/);

  // A planted symlink at the socket path is refused.
  rmSync(server.socket);
  symlinkSync(join(f.root, "elsewhere"), server.socket);
  await f.expectServerFailure({}, /symbolic link/);

  // A world-readable state directory is refused.
  rmSync(server.socket);
  chmodSync(directory, 0o755);
  await f.expectServerFailure({}, /permissions are too open/);
  chmodSync(directory, 0o700);

  // A world-readable database is refused.
  chmodSync(join(directory, DB_NAME), 0o644);
  await f.expectServerFailure({}, /permissions are too open/);
  chmodSync(join(directory, DB_NAME), 0o600);

  // With every path repaired a fresh server starts and serves.
  const restarted = await f.startServer().ready();
  const alice = f.ipcJoin("Alice");
  assert.equal(f.peers(alice.file).length, 1);
  await restarted.stop();
});

test("state directory symlinks and overlong paths are rejected before any write", async (t) => {
  const f = fixture(t);
  const realState = join(f.root, "real-state");
  mkdirSync(realState, { mode: 0o700 });
  const linkState = join(f.root, "link-state");
  symlinkSync(realState, linkState);

  // A symlinked XDG_STATE_HOME is refused and its writable target is untouched.
  await f.expectServerFailure({ stateHome: linkState }, /symbolic link/);
  assert.ok(!existsSync(join(realState, "project-comms")), "target must not get a state directory");
  assert.ok(!existsSync(join(realState, "project-comms", DB_NAME)), "target must not get a database");

  // An intermediate symlink component is refused the same way.
  await f.expectServerFailure({ stateHome: join(linkState, "nested") }, /symbolic link/);
  assert.ok(!existsSync(join(realState, "nested")), "nothing may be created below the symlink");

  // A path too long for sockaddr_un fails before creating anything.
  const longState = join(f.root, "s".repeat(120));
  await f.expectServerFailure({ stateHome: longState }, /too long for a Unix socket/);
  assert.ok(!existsSync(longState), "the overlong state directory must not be created");
});

test("frame, path and resource bounds are enforced", async (t) => {
  const f = fixture(t);
  await f.startServer().ready();
  const alice = f.ipcJoin("Alice");
  const socket = f.onlySocket();

  // Zero and oversized frame lengths are dropped before any allocation.
  assert.equal((await rawExchange(socket, "", { length: 0 })).data.length, 0);
  assert.equal((await rawExchange(socket, "", { length: MAX_REQUEST_BYTES + 1 })).data.length, 0);

  // Malformed JSON and unknown fields are refused by the protocol.
  assert.equal(decodeReply(await rawExchange(socket, "not json")).error, "invalid request");
  assert.equal(
    decodeReply(await rawExchange(socket, JSON.stringify({ version: 1, op: "peers", token: alice.token, bogus: 1 }))).error,
    "invalid request",
  );
  assert.equal(
    decodeReply(await rawExchange(socket, JSON.stringify({ version: 2, op: "peers", token: alice.token }))).error,
    "unsupported protocol version",
  );
  assert.equal(
    decodeReply(await rawExchange(socket, JSON.stringify({ version: 1, op: "join", name: "X", token: alice.token }))).error,
    "unexpected field token",
  );
  assert.equal(
    decodeReply(await rawExchange(socket, JSON.stringify({ version: 1, op: "peers", token: alice.token, name: "X" }))).error,
    "unexpected field name",
  );

  // Message text and enrollment names are bounded.
  f.denied(
    f.call(f.repo, ["ipc", "send", "p_missing"], { tokenFile: alice.file, input: "x".repeat(MAX_TEXT_BYTES + 1) }),
    /message text exceeds the size limit/,
  );
  f.denied(
    f.call(f.repo, ["ipc", "send", "p_missing"], { tokenFile: alice.file, input: "" }),
    /message text must not be empty|requires message text/,
  );
  f.denied(f.call(f.repo, ["ipc", "join", "n".repeat(65)]), /too long/);
  f.denied(f.call(f.repo, ["ipc", "join", "   "]), /must not be empty/);

  // A Unix socket path longer than sockaddr_un allows is refused up front.
  const longState = join(f.root, "s".repeat(120));
  f.denied(
    f.call(f.repo, ["ipc", "peers"], { tokenFile: alice.file, extraEnv: { XDG_STATE_HOME: longState } }),
    /too long for a Unix socket/,
  );
  f.denied(
    f.call(f.repo, ["ipc", "peers"], { tokenFile: alice.file, extraEnv: { XDG_STATE_HOME: "relative/state" } }),
    /must be an absolute path/,
  );

  // A maximum-sized text is still delivered intact.
  const bob = f.ipcJoin("Bob");
  const bobPeer = peerEntry(f.peers(alice.file), "Bob");
  const body = "z".repeat(MAX_TEXT_BYTES);
  assert.equal(f.send(alice.file, bobPeer.id, body).text.length, MAX_TEXT_BYTES);
  assert.equal(f.inbox(bob.file)[0].text.length, MAX_TEXT_BYTES);
});

test("slow stdin on ipc send and reply does not stall other clients", async (t) => {
  const f = fixture(t);
  await f.startServer().ready();

  const alice = f.ipcJoin("Alice");
  const bob = f.ipcJoin("Bob");
  const roster = f.peers(alice.file);
  const alicePeer = peerEntry(roster, "Alice");
  const bobPeer = peerEntry(roster, "Bob");

  // Spawn ipc send leaving stdin open; other clients must not be stalled.
  const sendProc = spawn(bin, ["ipc", "send", bobPeer.id], {
    cwd: f.repo,
    env: { ...f.env, PROJECT_COMMS_TOKEN_FILE: alice.file },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let sendStdout = "";
  let sendStderr = "";
  sendProc.stdout.setEncoding("utf8").on("data", (c) => (sendStdout += c));
  sendProc.stderr.setEncoding("utf8").on("data", (c) => (sendStderr += c));

  await sleep(100);
  assert.equal(f.peers(bob.file).length, 2);
  const msgToAlice = f.send(bob.file, alicePeer.id, "while slow send waits");
  assert.equal(msgToAlice.text, "while slow send waits");

  sendProc.stdin.end("slow send body");
  const sendExit = await new Promise((resolve) => sendProc.once("close", resolve));
  assert.equal(sendExit, 0, sendStderr);
  assert.equal(JSON.parse(sendStdout).text, "slow send body");
  assert.ok(f.inbox(bob.file).some((m) => m.text === "slow send body"));

  // Repeat for ipc reply with open stdin.
  const replyProc = spawn(bin, ["ipc", "reply", msgToAlice.id], {
    cwd: f.repo,
    env: { ...f.env, PROJECT_COMMS_TOKEN_FILE: alice.file },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let replyStdout = "";
  let replyStderr = "";
  replyProc.stdout.setEncoding("utf8").on("data", (c) => (replyStdout += c));
  replyProc.stderr.setEncoding("utf8").on("data", (c) => (replyStderr += c));

  await sleep(100);
  assert.equal(f.peers(bob.file).length, 2);

  replyProc.stdin.end("slow reply body");
  const replyExit = await new Promise((resolve) => replyProc.once("close", resolve));
  assert.equal(replyExit, 0, replyStderr);
  assert.equal(JSON.parse(replyStdout).replyTo, msgToAlice.id);
  assert.ok(f.inbox(bob.file).some((m) => m.text === "slow reply body"));
});

test("SIGTERM shuts down serve cleanly and removes its socket", async (t) => {
  const f = fixture(t);
  const server = await f.startServer().ready();
  assert.equal(existsSync(server.socket), true);

  server.child.kill("SIGTERM");
  const exit = await server.waitForExit(5_000);
  assert.ok(exit, "server did not exit on SIGTERM");
  assert.equal(exit.code, 0, server.stderr());
  assert.equal(existsSync(server.socket), false, "socket should be removed on graceful shutdown");
});

test("ipc batch, keep-alive framing, and direct-CLI cache invalidation", async (t) => {
  const f = fixture(t);
  const server = await f.startServer().ready();

  const alice = f.ipcJoin("Alice");
  const bob = f.ipcJoin("Bob");
  const bobPeer = peerEntry(f.peers(alice.file), "Bob");

  // Warm serve caches.
  assert.equal(f.peers(alice.file).length, 2);
  assert.deepEqual(f.inbox(bob.file), []);

  // Mutate via direct CLI bypassing serve; PRAGMA data_version must invalidate caches.
  const direct = f.directJoin(f.repo, "Direct");
  f.ok(
    f.call(f.repo, ["send", bobPeer.id, "from direct cli"], {
      extraEnv: { PROJECT_COMMS_SESSION: direct.token },
    }),
  );
  const afterDirectPeers = f.peers(alice.file);
  assert.ok(afterDirectPeers.some((p) => p.name === "Direct"), "roster cache must invalidate on direct join");
  const afterDirectInbox = f.inbox(bob.file);
  assert.deepEqual(afterDirectInbox.map((m) => m.text), ["from direct cli"]);

  // Keep-alive multi-frame raw socket exchange.
  const kaReplies = await new Promise((resolve, reject) => {
    const sock = net.createConnection(server.socket);
    const out = [];
    let buf = Buffer.alloc(0);
    const sendNext = (idx) => {
      const req = idx === 0
        ? { version: 1, op: "peers", token: alice.token, keep_alive: true }
        : { version: 1, op: "inbox", token: bob.token, keep_alive: false };
      sock.write(encodeFrame(JSON.stringify(req)));
    };
    sock.on("connect", () => sendNext(0));
    sock.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= 4) {
        const len = buf.readUInt32BE(0);
        if (buf.length < 4 + len) break;
        out.push(JSON.parse(buf.subarray(4, 4 + len).toString("utf8")));
        buf = buf.subarray(4 + len);
        if (out.length === 1) sendNext(1);
      }
    });
    sock.on("close", () => resolve(out));
    sock.on("error", reject);
  });
  assert.equal(kaReplies.length, 2);
  assert.equal(kaReplies[0].ok, true);
  assert.equal(kaReplies[0].peers.length, 3);
  assert.equal(kaReplies[1].ok, true);
  assert.equal(kaReplies[1].messages.length, 1);

  // ipc batch streams multiple requests (including group-committed writes) on one connection.
  const batchInput = [
    JSON.stringify({ op: "peers" }),
    JSON.stringify({ op: "send", peer: bobPeer.id, text: "batch 1" }),
    JSON.stringify({ op: "send", peer: bobPeer.id, text: "batch 2" }),
    JSON.stringify({ op: "send", peer: "p_missing_peer_00000000", text: "should fail isolated" }),
    JSON.stringify({ op: "send", peer: bobPeer.id, text: "batch 3" }),
  ].join("\n") + "\n";
  const batchLines = f
    .ok(f.call(f.repo, ["ipc", "batch"], { tokenFile: alice.file, input: batchInput }))
    .split("\n")
    .map((line) => JSON.parse(line));
  assert.equal(batchLines.length, 5);
  assert.equal(batchLines[0].ok, true);
  assert.equal(batchLines[1].ok, true);
  assert.equal(batchLines[2].ok, true);
  assert.equal(batchLines[3].ok, false);
  assert.equal(batchLines[4].ok, true);
  assert.deepEqual(
    f.inbox(bob.file).map((m) => m.text),
    ["from direct cli", "batch 1", "batch 2", "batch 3"],
  );

  // Direct CLI withdraw must immediately invalidate serve's auth cache.
  f.ok(f.call(f.repo, ["withdraw"], { extraEnv: { PROJECT_COMMS_SESSION: direct.token } }));
  f.denied(f.call(f.repo, ["ipc", "peers"], { tokenFile: direct.file }), /withdrawn/);
});

test("ipc parity: activity, operator join, send --reply-to, and inbox --follow", async (t) => {
  const f = fixture(t);
  await f.startServer().ready();

  const alice = f.ipcJoin("Alice");
  const opToken = f.ok(f.call(f.repo, ["ipc", "join", "--operator"]));
  const opFile = f.writeToken(opToken);

  const actSet = JSON.parse(
    f.ok(f.call(f.repo, ["ipc", "activity", "--text", "reviewing"], { tokenFile: alice.file })),
  );
  assert.equal(actSet.activity, "reviewing");
  const actClear = JSON.parse(
    f.ok(f.call(f.repo, ["ipc", "activity", "--text", ""], { tokenFile: alice.file })),
  );
  assert.equal(actClear.activity, null);

  const roster = f.peers(alice.file);
  const alicePeer = peerEntry(roster, "Alice");
  const opPeer = peerEntry(roster, "operatore");

  const opMsg = f.send(opFile, alicePeer.id, "operator hello");
  assert.equal(opMsg.fromDisplay, "operatore");

  const threaded = JSON.parse(
    f.ok(
      f.call(f.repo, ["ipc", "send", "--reply-to", opMsg.id, opPeer.id], {
        tokenFile: alice.file,
        input: "reply via flag",
      }),
    ),
  );
  assert.equal(threaded.replyTo, opMsg.id);

  // Start ipc inbox --follow and verify live streaming without stalling other clients.
  const follower = spawn(bin, ["ipc", "inbox", "--follow"], {
    cwd: f.repo,
    env: { ...f.env, PROJECT_COMMS_TOKEN_FILE: alice.file },
    stdio: ["ignore", "pipe", "pipe"],
  });
  t.after(() => {
    if (follower.exitCode === null && follower.signalCode === null) follower.kill("SIGKILL");
  });
  const lines = [];
  let partial = "";
  follower.stdout.setEncoding("utf8").on("data", (chunk) => {
    partial += chunk;
    for (;;) {
      const idx = partial.indexOf("\n");
      if (idx === -1) break;
      lines.push(JSON.parse(partial.slice(0, idx)));
      partial = partial.slice(idx + 1);
    }
  });

  assert.ok(await waitFor(() => lines.length >= 1, 5_000), "follower did not emit initial message");
  assert.equal(lines[0].text, "operator hello");

  f.send(opFile, alicePeer.id, "second streamed message");
  assert.ok(await waitFor(() => lines.length >= 2, 5_000), "follower did not stream new message");
  assert.equal(lines[1].text, "second streamed message");
  follower.kill("SIGTERM");
});

test("ipc peers paginates cleanly past 512 peers", async (t) => {
  const f = fixture(t);
  await f.startServer().ready();

  const alice = f.ipcJoin("Alice");
  const joins = Array.from({ length: 514 }, (_, i) =>
    JSON.stringify({ op: "join", name: `peer-${i}` }),
  ).join("\n") + "\n";
  const out = f.ok(f.call(f.repo, ["ipc", "batch"], { tokenFile: alice.file, input: joins }));
  assert.equal(out.split("\n").length, 514);

  const roster = f.peers(alice.file);
  assert.equal(roster.length, 515);
});
