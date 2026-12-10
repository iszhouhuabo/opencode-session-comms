import assert from "node:assert/strict";
import { execFile, spawn, spawnSync } from "node:child_process";
import { on, once } from "node:events";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, symlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const reference = fileURLToPath(new URL("../node/comms.mjs", import.meta.url));
const rustBin = process.env.PROJECT_COMMS_BIN;
const [bin, ...prefix] = rustBin ? [rustBin] : [process.execPath, reference];
const exec = promisify(execFile);

function fixture(t) {
  const root = mkdtempSync(join(tmpdir(), "project-comms-test-"));
  t.after(() => rmSync(root, { force: true, recursive: true }));
  const home = join(root, "home");
  mkdirSync(home);
  const state = join(home, "state");
  const env = { PATH: process.env.PATH, HOME: home, XDG_STATE_HOME: state };
  const repo = join(root, "repo");
  const linked = join(root, "linked");
  const other = join(root, "other");
  const git = (...args) => {
    const result = spawnSync("git", args, { cwd: root, env, encoding: "utf8" });
    assert.equal(result.status, 0, result.stderr || String(result.error));
  };
  git("init", "-q", "-b", "main", repo);
  git("-C", repo, "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "Initial", "--allow-empty");
  git("-C", repo, "worktree", "add", "-qb", "linked", linked);
  git("clone", "-q", repo, other);

  const opts = (cwd, token, extra) => ({
    cwd,
    env: { ...env, ...(token ? { PROJECT_COMMS_SESSION: token } : {}), ...extra },
    encoding: "utf8",
  });
  const invoke = (cwd, token, args, extra, input) =>
    spawnSync(bin, [...prefix, ...args], { ...opts(cwd, token, extra), input, timeout: 10_000 });
  const output = (cwd, token, ...args) => {
    const result = invoke(cwd, token, args);
    assert.equal(result.status, 0, result.stderr || String(result.error));
    return result.stdout.trim();
  };
  const json = (cwd, token, args, input) => {
    const result = invoke(cwd, token, args, undefined, input);
    assert.equal(result.status, 0, result.stderr || String(result.error));
    return JSON.parse(result.stdout);
  };
  return {
    root, repo, linked, other, state, opts, invoke, output, json,
    join: (cwd, name) => output(cwd, null, "join", "--name", name),
    joinOperator: (cwd) => output(cwd, null, "join", "--operator"),
    peers: (cwd, token) => JSON.parse(output(cwd, token, "peers")),
    inbox: (cwd, token, ...args) => output(cwd, token, "inbox", ...args).split("\n").filter(Boolean).map(JSON.parse),
  };
}

test("linked worktrees share peers and durable threaded messages", (t) => {
  const f = fixture(t);
  const alice = f.join(f.repo, "OpenCode");
  const bob = f.join(f.linked, "Codex");
  const charlie = f.join(f.repo, "Third peer");
  const peers = f.peers(f.repo, alice);
  const a = peers.find((p) => p.self);
  const b = peers.find((p) => p.name === "Codex");
  assert.equal(peers.length, 3);
  assert.deepEqual(Object.keys(a).sort(), ["activity", "id", "lastSeenAt", "name", "self", "worktree"]);
  assert.equal(a.name, "OpenCode");
  assert.equal(a.worktree, f.repo);
  assert.equal(b.worktree, f.linked);
  assert.equal(b.self, false);
  assert.equal(b.activity, null);
  assert.ok(Number.isInteger(b.lastSeenAt));

  f.output(f.linked, bob, "activity", "--text", "Checking tests");
  assert.equal(f.peers(f.repo, alice).find((p) => p.id === b.id).activity, "Checking tests");
  assert.equal(JSON.parse(f.output(f.linked, bob, "activity", "--text", "")).activity, null);

  const message = JSON.parse(f.output(f.repo, alice, "send", "--to", b.id, "--text", "Which tests?\nReply with paths."));
  assert.deepEqual({ ...message, id: "", createdAt: 0 }, {
    id: "", from: a.id, to: b.id, text: "Which tests?\nReply with paths.", replyTo: null, createdAt: 0,
  });
  assert.equal(typeof message.id, "string");
  assert.ok(Number.isInteger(message.createdAt));
  assert.deepEqual(f.inbox(f.linked, bob), [message]);
  assert.deepEqual(f.inbox(f.repo, alice), []);
  assert.notEqual(f.invoke(f.repo, alice, ["send", "--to", b.id, "--text", "x".repeat(65_536)]).status, 0);
  assert.notEqual(f.invoke(f.repo, charlie, ["send", "--to", a.id, "--text", "Forged reply", "--reply-to", message.id]).status, 0);
  assert.notEqual(f.invoke(f.repo, charlie, ["inbox", "--after", message.id]).status, 0);

  const reply = JSON.parse(f.output(f.linked, bob, "send", "--to", a.id, "--text", "test/api.test.mjs", "--reply-to", message.id));
  assert.equal(reply.replyTo, message.id);
  assert.deepEqual(f.inbox(f.repo, alice), [reply]);
  assert.deepEqual(f.inbox(f.linked, bob, "--after", message.id), []);

  const literal = JSON.parse(f.output(f.repo, alice, "send", "--to", b.id, "--text", "--help"));
  assert.equal(literal.text, "--help");
  assert.deepEqual(f.inbox(f.linked, bob, "--after", message.id), [literal]);
});

test("independent clones, invalid sessions, and caller-supplied Git overrides cannot cross the project boundary", (t) => {
  const f = fixture(t);
  const alice = f.join(f.repo, "Alice");
  const outsider = f.join(f.other, "Outsider");
  const a = f.peers(f.repo, alice)[0];
  const o = f.peers(f.other, outsider)[0];
  assert.deepEqual(f.peers(f.repo, alice).map((p) => p.id), [a.id]);
  const rejected = [
    f.invoke(f.other, outsider, ["send", "--to", a.id, "--text", "Cross project"]),
    f.invoke(f.repo, alice, ["send", "--to", o.id, "--text", "Cross project"]),
    f.invoke(f.other, alice, ["peers"]),
    f.invoke(f.other, alice, ["peers"], { GIT_DIR: join(f.repo, ".git"), GIT_WORK_TREE: f.repo }),
    f.invoke(f.repo, a.id, ["inbox"]),
    f.invoke(f.repo, null, ["peers"]),
    f.invoke(f.root, null, ["join", "--name", "No repository"]),
  ];
  for (const result of rejected) {
    assert.notEqual(result.status, 0);
    assert.equal(result.stdout, "");
    assert.ok(result.stderr);
    assert.ok(!result.stderr.includes(alice));
  }
  assert.deepEqual(f.inbox(f.repo, alice), []);
});

test("follow resumes at a message ID and streams new messages once and in order", async (t) => {
  const f = fixture(t);
  const alice = f.join(f.repo, "Alice");
  const bob = f.join(f.linked, "Bob");
  const b = f.peers(f.linked, bob).find((p) => p.self);
  const send = async (text) => JSON.parse((await exec(bin, [...prefix, "send", "--to", b.id, "--text", text], f.opts(f.repo, alice))).stdout);
  const first = await send("Before follow");
  const follower = spawn(bin, [...prefix, "inbox", "--after", first.id, "--follow"], f.opts(f.linked, bob));
  const closed = once(follower, "close");
  const lines = on(createInterface({ input: follower.stdout }), "line", { signal: AbortSignal.timeout(10_000), close: ["close"] });
  try {
    const sent = await Promise.all([send("First sender process"), send("Concurrent sender process")]);
    const expected = f.inbox(f.linked, bob, "--after", first.id);
    assert.equal(expected.length, 2);
    assert.deepEqual(new Set(expected.map((m) => m.id)), new Set(sent.map((m) => m.id)));
    for (const message of expected) {
      const next = await lines.next();
      assert.equal(next.done, false);
      assert.deepEqual(JSON.parse(next.value[0]), message);
    }
    const last = await send("Sent while following");
    const next = await lines.next();
    assert.equal(next.done, false);
    assert.deepEqual(JSON.parse(next.value[0]), last);
    assert.deepEqual(f.inbox(f.linked, bob, "--after", last.id), []);
  } finally {
    follower.kill();
    await closed;
    await lines.return();
  }
});

test("session secrets stay out of stored bytes and unsafe state paths are refused", async (t) => {
  const f = fixture(t);
  const help = f.invoke(f.root, null, ["--help"]);
  assert.equal(help.status, 0, help.stderr);
  assert.match(help.stdout, /project-comms/);
  const start = (cwd, name) => exec(bin, [...prefix, "join", "--name", name], f.opts(cwd));
  const joined = await Promise.all(Array.from({ length: rustBin ? 8 : 2 }, (_, index) =>
    start(index % 2 === 0 ? f.repo : f.linked, `Peer ${index}`),
  ));
  const tokens = joined.map(({ stdout }) => stdout.trim());
  assert.equal(new Set(tokens).size, joined.length);
  assert.equal(f.peers(f.repo, tokens[0]).length, joined.length);
  const dir = join(f.state, "project-comms");
  assert.equal(statSync(dir).mode & 0o777, 0o700);
  const names = readdirSync(dir);
  assert.ok(names.length);
  for (const name of names) {
    const path = join(dir, name);
    assert.equal(statSync(path).mode & 0o777, 0o600);
    const bytes = readFileSync(path);
    assert.ok(tokens.every((token) => !bytes.includes(token)), "plaintext bearer token was persisted");
  }

  chmodSync(dir, 0o755);
  assert.notEqual(f.invoke(f.repo, tokens[0], ["peers"]).status, 0);
  assert.equal(statSync(dir).mode & 0o777, 0o755);
  chmodSync(dir, 0o700);

  const database = names.find((name) => !/-(wal|shm|journal)$/.test(name));
  assert.ok(database);
  chmodSync(join(dir, database), 0o644);
  assert.notEqual(f.invoke(f.repo, tokens[0], ["peers"]).status, 0);
  assert.equal(statSync(join(dir, database)).mode & 0o777, 0o644);
  chmodSync(join(dir, database), 0o600);

  const symlinkState = join(f.root, "symlink-state");
  mkdirSync(symlinkState);
  symlinkSync(dir, join(symlinkState, "project-comms"));
  assert.notEqual(f.invoke(f.repo, tokens[0], ["peers"], { XDG_STATE_HOME: symlinkState }).status, 0);

  const symlinkDbState = join(f.root, "symlink-db-state");
  const symlinkDbDir = join(symlinkDbState, "project-comms");
  mkdirSync(symlinkDbDir, { mode: 0o700, recursive: true });
  symlinkSync(join(dir, database), join(symlinkDbDir, database));
  assert.notEqual(f.invoke(f.repo, tokens[0], ["peers"], { XDG_STATE_HOME: symlinkDbState }).status, 0);
});

if (rustBin) {
  test("Rust help shows the everyday commands without opening project state", (t) => {
    const cwd = mkdtempSync(join(tmpdir(), "project-comms-help-"));
    t.after(() => rmSync(cwd, { force: true, recursive: true }));
    const state = join(cwd, "state");
    const options = { cwd, env: { HOME: cwd, XDG_STATE_HOME: state }, encoding: "utf8", timeout: 5000 };
    const help = spawnSync(rustBin, ["--help"], options);
    assert.equal(help.status, 0, help.stderr || String(help.error));
    assert.equal(help.stderr, "");
    const everyday = help.stdout.split("Everyday commands:\n")[1]?.split("\n\n")[0];
    assert.ok(everyday, "missing everyday commands section");
    assert.deepEqual([...everyday.matchAll(/^  project-comms (\w+)/gm)].map((match) => match[1]),
      ["send", "inbox", "reply", "peers"]);
    assert.match(help.stdout, /join --operator/);
    assert.doesNotMatch(help.stdout, /\bproject-comms (?:activity|withdraw|migrate|native)\b|--follow|--reply-to/);
    assert.match(help.stdout, /See README\.md for/);
    const bare = spawnSync(rustBin, [], options);
    assert.equal(bare.status, 2);
    assert.equal(bare.stdout, "");
    assert.equal(bare.stderr, help.stdout);
    assert.equal(existsSync(state), false);
  });

  const selfOf = (f, cwd, token) => f.peers(cwd, token).find((peer) => peer.self);
  const refused = (result) => {
    assert.notEqual(result.status, 0, result.stdout || "expected failure");
    assert.equal(result.stdout, "");
    assert.ok(result.stderr);
    return result;
  };
  const identityJson = (identity) => JSON.stringify(identity);
  const observeJson = (identity, ifRevision, title) => {
    const payload = { identity, ifRevision };
    if (title !== undefined) payload.title = title;
    return JSON.stringify(payload);
  };
  const bind = (f, cwd, token, identity) => f.json(cwd, token, ["native", "bind"], identityJson(identity));
  const observe = (f, cwd, token, identity, ifRevision, title) =>
    f.json(cwd, token, ["native", "observe"], observeJson(identity, ifRevision, title));
  const titled = (f, cwd, name, harness, title, suffix) => {
    const token = f.join(cwd, name);
    const identity = { harness, store: `store-${suffix}`, session: `ses_${suffix}` };
    assert.deepEqual(bind(f, cwd, token, identity), { revision: 0 });
    assert.deepEqual(observe(f, cwd, token, identity, 0, title), { revision: 1 });
    return { token, identity, id: selfOf(f, cwd, token).id, title };
  };

  test("Rust resumes past an entire SQLite page", (t) => {
    const f = fixture(t);
    const a = f.join(f.repo, "Alice");
    const b = f.join(f.linked, "Bob");
    const recipient = f.peers(f.linked, b).find((peer) => peer.self).id;
    const messages = Array.from({ length: 205 }, (_, i) =>
      JSON.parse(f.output(f.repo, a, "send", "--to", recipient, "--text", `Message ${i}`)),
    );
    assert.deepEqual(f.inbox(f.linked, b), messages);
    assert.deepEqual(f.inbox(f.linked, b, "--after", messages[199].id), messages.slice(200));
  });

  test("Rust versions its database without adopting or changing the Node inbox", (t) => {
    const f = fixture(t);
    const legacy = spawnSync(process.execPath, [reference, "join", "--name", "Legacy"], f.opts(f.repo));
    assert.equal(legacy.status, 0, legacy.stderr);
    const dir = join(f.state, "project-comms");
    const legacyPath = join(dir, "comms.db");
    const snapshot = readFileSync(legacyPath);

    const token = f.join(f.repo, "Rust");
    assert.deepEqual(f.peers(f.repo, token).map((peer) => peer.name), ["Rust"]);
    assert.notEqual(f.invoke(f.repo, legacy.stdout.trim(), ["peers"]).status, 0);
    assert.deepEqual(readFileSync(legacyPath), snapshot);

    const rustPath = join(dir, "comms-v2.db");
    const db = new DatabaseSync(rustPath);
    try {
      assert.equal(db.prepare("PRAGMA user_version").get().user_version, 2);
      assert.notEqual(db.prepare("PRAGMA application_id").get().application_id, 0);
      assert.equal(db.prepare("PRAGMA journal_mode").get().journal_mode, "wal");
      db.exec("PRAGMA user_version = 3");
    } finally {
      db.close();
    }
    const futureBytes = readFileSync(rustPath);
    const future = f.invoke(f.repo, token, ["peers"]);
    assert.notEqual(future.status, 0);
    assert.equal(future.stdout, "");
    assert.match(future.stderr, /version/i);
    assert.deepEqual(readFileSync(rustPath), futureBytes);
    assert.deepEqual(readFileSync(legacyPath), snapshot);

    const malformed = new DatabaseSync(rustPath);
    try {
      // Same marker and column names, but seq is no longer a generated key.
      malformed.exec(`
        PRAGMA user_version = 2;
        ALTER TABLE messages RENAME TO old_messages;
        CREATE TABLE messages AS SELECT * FROM old_messages;
        DROP TABLE old_messages;
      `);
    } finally {
      malformed.close();
    }
    const malformedBytes = readFileSync(rustPath);
    const badSchema = f.invoke(f.repo, token, ["peers"]);
    assert.notEqual(badSchema.status, 0);
    assert.equal(badSchema.stdout, "");
    assert.match(badSchema.stderr, /schema|incompatible/i);
    assert.deepEqual(readFileSync(rustPath), malformedBytes);

    const foreignState = join(f.root, "foreign-state");
    const foreignDir = join(foreignState, "project-comms");
    mkdirSync(foreignDir, { mode: 0o700, recursive: true });
    const foreignFile = join(foreignDir, "comms-v2.db");
    const foreign = new DatabaseSync(foreignFile);
    try {
      // This is a user table: only names with the literal sqlite_ prefix are reserved.
      foreign.exec("CREATE TABLE sqliteScratch (id INTEGER)");
    } finally {
      foreign.close();
    }
    chmodSync(foreignFile, 0o600);
    const foreignBytes = readFileSync(foreignFile);
    const refusedJoin = f.invoke(f.repo, null, ["join", "--name", "Stray"], { XDG_STATE_HOME: foreignState });
    assert.notEqual(refusedJoin.status, 0);
    assert.equal(refusedJoin.stdout, "");
    assert.deepEqual(readFileSync(foreignFile), foreignBytes);
  });

  test("Rust refuses a database with a hot rollback journal without recovering it", (t) => {
    const f = fixture(t);
    const token = f.join(f.repo, "Journal");
    const dir = join(f.state, "project-comms");
    const path = join(dir, "comms-v2.db");
    const db = new DatabaseSync(path);
    try {
      const seed = db.prepare("SELECT id FROM peers").get();
      assert.ok(seed, "v2 seed peer is missing");
      // A single short update may stay in cache. Bulk-fill valid same-project
      // peers so the killed writer dirties pages across many of them.
      db.prepare(`
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 256)
        INSERT INTO peers
          (id, project, name, worktree, token_hash, activity, enrollment, withdrawn, created_at, last_seen_at)
        SELECT 'p_bulk_' || printf('%04d', i), project, 'Bulk ' || i, worktree,
               'bulk_hash_' || printf('%04d', i), hex(randomblob(512)),
               enrollment, withdrawn, created_at, last_seen_at
        FROM peers, n
        WHERE peers.id = ?1
      `).run(seed.id);
      db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
      assert.ok(db.prepare("PRAGMA page_count").get().page_count > 16, "bulk seed did not span enough pages");
      assert.equal(db.prepare("PRAGMA journal_mode = DELETE").get().journal_mode, "delete");
    } finally {
      db.close();
    }
    const writer = spawnSync(process.execPath, ["--input-type=module", "-e", `
      import { DatabaseSync } from "node:sqlite";
      const db = new DatabaseSync(process.argv[1]);
      db.exec("PRAGMA cache_size = 2; BEGIN IMMEDIATE; UPDATE peers SET activity = hex(randomblob(512))");
      process.kill(process.pid, "SIGKILL");
    `, path], { ...f.opts(f.repo), timeout: 10_000 });
    assert.equal(writer.signal, "SIGKILL", writer.stderr || String(writer.error));

    const journal = `${path}-journal`;
    assert.ok(existsSync(journal), "hot rollback journal was not created");
    chmodSync(journal, 0o600);
    const reader = new DatabaseSync(path, { readOnly: true });
    try {
      // A read-only connection cannot recover a hot rollback journal.
      assert.throws(() => reader.prepare("PRAGMA user_version").get(),
        (error) => (error.errcode & 255) === 8);
    } finally {
      reader.close();
    }
    const dbBefore = readFileSync(path);
    const journalBefore = readFileSync(journal);
    const refusedPeers = f.invoke(f.repo, token, ["peers"]);
    assert.notEqual(refusedPeers.status, 0);
    assert.equal(refusedPeers.stdout, "");
    assert.ok(readFileSync(path).equals(dbBefore), "refusal changed the database bytes");
    assert.ok(readFileSync(journal).equals(journalBefore), "refusal changed the rollback journal");
  });

  test("Rust refuses a foreign database without recovering its rollback journal", (t) => {
    const f = fixture(t);
    const dir = join(f.state, "project-comms");
    mkdirSync(dir, { mode: 0o700, recursive: true });
    const path = join(dir, "comms-v2.db");
    const db = new DatabaseSync(path);
    try {
      db.exec(`
        CREATE TABLE unrelated (payload BLOB);
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i < 32)
        INSERT INTO unrelated SELECT zeroblob(8192) FROM n;
      `);
    } finally {
      db.close();
    }
    chmodSync(path, 0o600);
    const writer = spawnSync(process.execPath, ["--input-type=module", "-e", `
      import { DatabaseSync } from "node:sqlite";
      const db = new DatabaseSync(process.argv[1]);
      db.exec("PRAGMA cache_size = 2; BEGIN IMMEDIATE; UPDATE unrelated SET payload = randomblob(8192)");
      process.kill(process.pid, "SIGKILL");
    `, path], { ...f.opts(f.repo), timeout: 10_000 });
    assert.equal(writer.signal, "SIGKILL", writer.stderr || String(writer.error));

    const reader = new DatabaseSync(path, { readOnly: true });
    try {
      // A read-only connection cannot recover a hot rollback journal.
      assert.throws(() => reader.prepare("PRAGMA user_version").get(),
        (error) => (error.errcode & 255) === 8);
    } finally {
      reader.close();
    }
    const journal = `${path}-journal`;
    chmodSync(journal, 0o600);
    const dbBefore = readFileSync(path);
    const journalBefore = readFileSync(journal);
    const refused = f.invoke(f.repo, null, ["join", "--name", "Stray"]);
    assert.notEqual(refused.status, 0);
    assert.equal(refused.stdout, "");
    assert.ok(readFileSync(path).equals(dbBefore), "refusal changed the database bytes");
    assert.ok(readFileSync(journal).equals(journalBefore), "refusal changed the rollback journal");
  });

  test("Rust reply routes by the exact received message across duplicate names", (t) => {
    const f = fixture(t);
    const first = f.join(f.repo, "Same");
    const second = f.join(f.linked, "Same");
    const recipient = f.join(f.repo, "Recipient");
    const selfId = (token, cwd) => f.peers(cwd, token).find((peer) => peer.self).id;
    const [firstId, secondId, recipientId] = [
      selfId(first, f.repo), selfId(second, f.linked), selfId(recipient, f.repo),
    ];
    const one = JSON.parse(f.output(f.repo, first, "send", "--to", recipientId, "--text", "from repo Same"));
    const two = JSON.parse(f.output(f.linked, second, "send", "--to", recipientId, "--text", "from linked Same"));
    const replyOne = JSON.parse(f.output(f.repo, recipient, "reply", one.id, "ack one"));
    const replyTwo = JSON.parse(f.output(f.repo, recipient, "reply", two.id, "ack two"));
    assert.deepEqual(
      { from: replyOne.from, to: replyOne.to, replyTo: replyOne.replyTo },
      { from: recipientId, to: firstId, replyTo: one.id },
    );
    assert.deepEqual(
      { from: replyTwo.from, to: replyTwo.to, replyTo: replyTwo.replyTo },
      { from: recipientId, to: secondId, replyTo: two.id },
    );

    const legacy = JSON.parse(f.output(f.repo, recipient, "send", "--to", firstId, "--text", "ack one", "--reply-to", one.id));
    const shape = ({ id, createdAt, ...message }) => message;
    assert.deepEqual(shape(replyOne), shape(legacy));

    const literal = JSON.parse(f.output(f.repo, recipient, "reply", one.id, "--help"));
    assert.equal(literal.text, "--help");
    assert.equal(literal.replyTo, one.id);
    const spaced = JSON.parse(f.output(f.repo, recipient, "reply", two.id, "two  spaces\nand a line"));
    assert.equal(spaced.text, "two  spaces\nand a line");

    assert.deepEqual(f.inbox(f.repo, first), [replyOne, legacy, literal]);
    assert.deepEqual(f.inbox(f.linked, second), [replyTwo, spaced]);
    assert.deepEqual(f.inbox(f.repo, recipient), [one, two]);
  });

  test("Rust reply rejects invalid originals without inserting", (t) => {
    const f = fixture(t);
    const alice = f.join(f.repo, "Alice");
    const bob = f.join(f.linked, "Bob");
    const eve = f.join(f.repo, "Eve");
    const other = f.join(f.other, "Other");
    const otherTwo = f.join(f.other, "Other Two");
    const selfId = (token, cwd) => f.peers(cwd, token).find((peer) => peer.self).id;
    const aliceId = selfId(alice, f.repo);
    const bobId = selfId(bob, f.linked);
    const otherTwoId = selfId(otherTwo, f.other);
    const sent = JSON.parse(f.output(f.repo, alice, "send", "--to", bobId, "--text", "hello"));
    const own = JSON.parse(f.output(f.repo, alice, "send", "--to", aliceId, "--text", "note"));
    const elsewhere = JSON.parse(f.output(f.other, other, "send", "--to", otherTwoId, "--text", "elsewhere"));
    const rejected = [
      f.invoke(f.repo, alice, ["reply", sent.id, "own outgoing"]),
      f.invoke(f.repo, eve, ["reply", sent.id, "forged"]),
      f.invoke(f.repo, alice, ["reply", "m_missing", "no such message"]),
      f.invoke(f.repo, alice, ["reply", elsewhere.id, "other project"]),
      f.invoke(f.repo, alice, ["reply", own.id, "wrong arity", "extra"]),
    ];
    for (const result of rejected) {
      assert.notEqual(result.status, 0);
      assert.equal(result.stdout, "");
      assert.ok(result.stderr);
    }
    assert.deepEqual(f.inbox(f.repo, alice), [own]);
    assert.deepEqual(f.inbox(f.linked, bob), [sent]);
    assert.deepEqual(f.inbox(f.other, otherTwo), [elsewhere]);

    const note = JSON.parse(f.output(f.repo, alice, "reply", own.id, "note to self"));
    assert.deepEqual(
      { from: note.from, to: note.to, replyTo: note.replyTo },
      { from: aliceId, to: aliceId, replyTo: own.id },
    );
    assert.deepEqual(f.inbox(f.repo, alice), [own, note]);
  });

  test("Rust reply rejects malformed arity before project or state access", (t) => {
    const f = fixture(t);
    const cases = [[], ["m_message"], ["m_message", "text", "extra"], ["--to", "p_peer", "text"], ["--to", "p_peer"]];
    for (const args of cases) {
      const result = f.invoke(f.root, null, ["reply", ...args]);
      assert.equal(result.status, 2, result.stderr);
      assert.equal(result.stdout, "");
      assert.match(result.stderr, /usage/i);
      assert.match(result.stderr, /reply/);
      assert.match(result.stderr, /MESSAGE/);
      assert.equal(existsSync(f.state), false);
    }
  });

  test("Rust operator enrollment labels direct sends without changing stable attribution", (t) => {
    const f = fixture(t);
    const invalid = f.invoke(f.root, null, ["join", "--operator", "--name", "Both"]);
    assert.equal(invalid.status, 2, invalid.stderr);
    assert.equal(invalid.stdout, "");
    assert.match(invalid.stderr, /usage/i);
    assert.equal(existsSync(f.state), false);

    const operator = f.joinOperator(f.repo);
    const recipient = f.join(f.linked, "Recipient");
    const operatorId = selfOf(f, f.repo, operator).id;
    const recipientId = selfOf(f, f.linked, recipient).id;

    const sent = f.json(f.repo, operator, ["send", recipientId, "operator hello"]);
    assert.deepEqual(
      { from: sent.from, to: sent.to, text: sent.text, fromDisplay: sent.fromDisplay },
      { from: operatorId, to: recipientId, text: "operator hello", fromDisplay: "operatore" },
    );
    assert.deepEqual(f.inbox(f.linked, recipient), [sent]);

    const ack = f.json(f.linked, recipient, ["reply", sent.id, "ack"]);
    assert.deepEqual(
      { from: ack.from, to: ack.to, replyTo: ack.replyTo, fromDisplay: ack.fromDisplay },
      { from: recipientId, to: operatorId, replyTo: sent.id, fromDisplay: undefined },
    );
    assert.deepEqual(f.inbox(f.repo, operator), [ack]);

    const final = f.json(f.repo, operator, ["reply", ack.id, "final"]);
    assert.deepEqual(
      { from: final.from, to: final.to, replyTo: final.replyTo, fromDisplay: final.fromDisplay },
      { from: operatorId, to: recipientId, replyTo: ack.id, fromDisplay: "operatore" },
    );
    assert.deepEqual(f.inbox(f.linked, recipient), [sent, final]);

    const ordinary = f.join(f.repo, "operatore");
    const normal = f.json(f.repo, ordinary, ["send", recipientId, "ordinary sender"]);
    assert.notEqual(normal.from, operatorId);
    assert.equal(normal.fromDisplay, undefined);
    assert.deepEqual(f.inbox(f.linked, recipient), [sent, final, normal]);
  });

  test("Rust native binding stores exact titles only by revision", (t) => {
    const f = fixture(t);
    const token = f.join(f.repo, "Native");
    const identity = { harness: "opencode", store: "store-native", session: "ses_native" };
    const unbound = selfOf(f, f.repo, token);
    assert.equal(unbound.harness, undefined);
    assert.equal(unbound.title, undefined);

    assert.deepEqual(bind(f, f.repo, token, identity), { revision: 0 });
    assert.deepEqual(bind(f, f.repo, token, identity), { revision: 0 });

    const usage = [
      f.invoke(f.repo, null, ["native", "bind"], undefined, identityJson(identity)),
      f.invoke(f.repo, token, ["native", "bind"], undefined, "{}"),
      f.invoke(f.repo, token, ["native", "bind"], undefined, "not json"),
      f.invoke(f.repo, token, ["native", "bind"], undefined, identityJson({ ...identity, private: true })),
      f.invoke(f.repo, token, ["native", "observe"], undefined, JSON.stringify({ identity, ifRevision: 0 })),
      f.invoke(f.repo, token, ["native", "observe"], undefined, JSON.stringify({ identity, title: "No revision" })),
      f.invoke(f.repo, token, ["native", "observe"], undefined,
        JSON.stringify({ identity, ifRevision: 0, title: "Private", transcript: ["secret"] })),
      f.invoke(f.repo, token, ["native", "observe"], undefined,
        observeJson({ ...identity, transcript: "secret" }, 0, "Private")),
    ];
    for (const result of usage) refused(result);

    const operator = f.joinOperator(f.repo);
    refused(f.invoke(f.repo, operator, ["native", "bind"], undefined,
      identityJson({ harness: "opencode", store: "store-operator", session: "ses_operator" })));
    const elsewhere = f.join(f.other, "Elsewhere");
    refused(f.invoke(f.repo, elsewhere, ["native", "bind"], undefined,
      identityJson({ harness: "opencode", store: "store-foreign", session: "ses_foreign" })));
    const viewer = f.join(f.linked, "Viewer");
    refused(f.invoke(f.repo, viewer, ["native", "observe"], undefined,
      observeJson(identity, 0, "Unbound")));

    assert.deepEqual(observe(f, f.repo, token, identity, 0, "Exact Title"), { revision: 1 });
    const peer = f.peers(f.linked, viewer).find((entry) => entry.id === unbound.id);
    assert.equal(peer.harness, "opencode");
    assert.equal(peer.title, "Exact Title");

    const stale = f.invoke(f.repo, token, ["native", "observe"], undefined,
      observeJson(identity, 0, "Stale Title"));
    refused(stale);
    assert.equal(f.peers(f.linked, viewer).find((entry) => entry.id === unbound.id).title, "Exact Title");

    assert.deepEqual(bind(f, f.repo, token, identity), { revision: 1 });
    refused(f.invoke(f.repo, token, ["native", "bind"], undefined,
      identityJson({ harness: "opencode", store: "store-other", session: "ses_other" })));
    refused(f.invoke(f.repo, viewer, ["native", "bind"], undefined, identityJson(identity)));

    assert.deepEqual(observe(f, f.repo, token, identity, 1, null), { revision: 2 });
    const cleared = f.peers(f.linked, viewer).find((entry) => entry.id === unbound.id);
    assert.ok(cleared.title == null);
    refused(f.invoke(f.repo, viewer, ["send", "Exact Title", "after clear"]));

    assert.deepEqual(observe(f, f.repo, token, identity, 2, "Renamed Title"), { revision: 3 });
    assert.equal(f.peers(f.linked, viewer).find((entry) => entry.id === unbound.id).title, "Renamed Title");
    refused(f.invoke(f.repo, viewer, ["send", "Exact Title", "stale title"]));

    const longTitle = `Native ${"title ".repeat(18)}exact`;
    assert.deepEqual(observe(f, f.repo, token, identity, 3, longTitle), { revision: 4 });
    assert.equal(f.peers(f.linked, viewer).find((entry) => entry.id === unbound.id).title, longTitle);
  });

  test("Rust positional send resolves exact titles only inside the selected harness", (t) => {
    const f = fixture(t);
    const sender = f.join(f.repo, "Sender");
    const exact = titled(f, f.repo, "Exact", "opencode", "CaseSensitive Ünicode 🚀", "exact");
    const open = titled(f, f.repo, "Open", "opencode", "Shared Title", "open");
    const agy = titled(f, f.linked, "Agy", "agy", "Shared Title", "agy");
    const onlyOpen = titled(f, f.repo, "Only Open", "opencode", "Only OpenCode", "onlyopen");
    const onlyAgy = titled(f, f.linked, "Only Agy", "agy", "Only Agy", "onlyagy");

    const sent = f.json(f.repo, sender, ["send", "CaseSensitive Ünicode 🚀", "line one\nline two --help"]);
    assert.equal(sent.to, exact.id);
    assert.equal(sent.text, "line one\nline two --help");
    assert.deepEqual(f.inbox(f.repo, exact.token), [sent]);
    refused(f.invoke(f.repo, sender, ["send", "casesensitive Ünicode 🚀", "case folded"]));
    assert.deepEqual(f.inbox(f.repo, exact.token), [sent]);

    const ambiguity = refused(f.invoke(f.repo, sender, ["send", "Shared Title", "ambiguous"]));
    assert.ok(ambiguity.stderr.includes(open.id));
    assert.ok(ambiguity.stderr.includes(agy.id));
    assert.ok(ambiguity.stderr.length < 4096);
    assert.deepEqual(f.inbox(f.repo, open.token), []);
    assert.deepEqual(f.inbox(f.linked, agy.token), []);

    const toAgy = f.json(f.repo, sender, ["send", "--harness", "agy", "Shared Title", "to agy"]);
    assert.equal(toAgy.to, agy.id);
    assert.deepEqual(f.inbox(f.linked, agy.token), [toAgy]);
    const toOpen = f.json(f.repo, sender, ["send", "--harness", "opencode", "Shared Title", "to open"]);
    assert.equal(toOpen.to, open.id);
    assert.deepEqual(f.inbox(f.repo, open.token), [toOpen]);

    refused(f.invoke(f.repo, sender, ["send", "--harness", "agy", "Only OpenCode", "wrong harness"]));
    refused(f.invoke(f.repo, sender, ["send", "--harness", "opencode", "Only Agy", "wrong harness"]));
    assert.deepEqual(f.inbox(f.repo, onlyOpen.token), []);
    assert.deepEqual(f.inbox(f.linked, onlyAgy.token), []);

    const duplicate = titled(f, f.repo, "Duplicate", "opencode", "Shared Title", "duplicate");
    const duplicateMiss = refused(f.invoke(f.repo, sender, ["send", "--harness", "opencode", "Shared Title", "duplicate"]));
    assert.ok(duplicateMiss.stderr.includes(open.id));
    assert.ok(duplicateMiss.stderr.includes(duplicate.id));
    assert.deepEqual(f.inbox(f.repo, open.token), [toOpen]);

    const thief = titled(f, f.repo, "Thief", "opencode", exact.id, "thief");
    const byId = f.json(f.repo, sender, ["send", exact.id, "id wins"]);
    assert.equal(byId.to, exact.id);
    assert.deepEqual(f.inbox(f.repo, exact.token), [sent, byId]);
    assert.deepEqual(f.inbox(f.repo, thief.token), []);

    const fake = `p_${"A".repeat(22)}`;
    const fakeTitle = titled(f, f.repo, "Fake ID", "opencode", fake, "fakeid");
    refused(f.invoke(f.repo, sender, ["send", fake, "must not resolve a title"]));
    assert.deepEqual(f.inbox(f.repo, fakeTitle.token), []);

    const foreign = titled(f, f.other, "Foreign", "opencode", "Foreign Title", "foreign");
    refused(f.invoke(f.repo, sender, ["send", "Foreign Title", "cross project"]));
    assert.deepEqual(f.inbox(f.other, foreign.token), []);
  });

  test("Rust positional send keeps literal bodies and legacy flags ID-only", (t) => {
    const f = fixture(t);
    const arity = [
      [], ["target"], ["target", "body", "extra"], ["--harness", "opencode", "target"],
      ["--harness", "bogus", "target", "body"], ["--to", "p_peer", "body"],
      ["--to", "p_peer", "--text"],
    ];
    for (const args of arity) {
      const result = f.invoke(f.root, null, ["send", ...args]);
      assert.equal(result.status, 2, result.stderr);
      assert.equal(result.stdout, "");
      assert.match(result.stderr, /usage/i);
      assert.equal(existsSync(f.state), false);
    }

    const sender = f.join(f.repo, "Sender");
    const target = titled(f, f.linked, "Target", "opencode", "Target Title", "target");
    const dash = titled(f, f.repo, "Dash", "opencode", "--team", "dash");

    const help = f.json(f.repo, sender, ["send", "Target Title", "--help"]);
    assert.equal(help.to, target.id);
    assert.equal(help.text, "--help");
    const spaced = f.json(f.repo, sender, ["send", "Target Title", "two  spaces\nand a line"]);
    assert.equal(spaced.to, target.id);
    assert.equal(spaced.text, "two  spaces\nand a line");
    const dashed = f.json(f.repo, sender, ["send", "--", "--team", "dash body"]);
    assert.equal(dashed.to, dash.id);
    assert.equal(dashed.text, "dash body");
    refused(f.invoke(f.repo, sender, ["send", "--team", "dash body"]));

    const byId = f.json(f.repo, sender, ["send", "--to", target.id, "--text", "legacy body"]);
    assert.equal(byId.to, target.id);
    assert.equal(byId.text, "legacy body");
    refused(f.invoke(f.repo, sender, ["send", "--to", "Target Title", "--text", "title is not an id"]));
    refused(f.invoke(f.repo, sender, ["send", "--harness", "opencode", "--to", target.id, "--text", "mixed"]));
    refused(f.invoke(f.repo, sender, ["send", "--to", target.id, "--text", "x", "extra"]));

    const fake = `p_${"B".repeat(22)}`;
    const fakeTitle = titled(f, f.repo, "Fake", "opencode", fake, "faketwo");
    refused(f.invoke(f.repo, sender, ["send", "--to", fake, "--text", "no fallback"]));
    assert.deepEqual(f.inbox(f.repo, fakeTitle.token), []);
    assert.deepEqual(f.inbox(f.linked, target.token), [help, spaced, byId]);
  });

  test("Rust withdraw hides the peer and blocks future mail while replay remains", async (t) => {
    const f = fixture(t);
    const alice = f.join(f.repo, "Alice");
    const bob = titled(f, f.linked, "Bob", "opencode", "Bob Title", "bob");
    const carol = f.join(f.repo, "Carol");
    const aliceId = selfOf(f, f.repo, alice).id;
    const bobId = bob.id;
    const carolId = selfOf(f, f.repo, carol).id;

    const first = f.json(f.repo, bob.token, ["send", aliceId, "before one"]);
    const second = f.json(f.repo, bob.token, ["send", aliceId, "before two"]);
    const toCarol = f.json(f.linked, bob.token, ["send", carolId, "to carol"]);
    const toBob = f.json(f.repo, alice, ["send", bobId, "to bob"]);

    assert.deepEqual(f.json(f.linked, bob.token, ["withdraw"]), { withdrawn: true });
    assert.deepEqual(f.json(f.linked, bob.token, ["withdraw"]), { withdrawn: true });
    assert.ok(!f.peers(f.repo, alice).some((peer) => peer.id === bobId));
    assert.ok(!f.peers(f.repo, carol).some((peer) => peer.id === bobId));

    refused(f.invoke(f.repo, alice, ["send", bobId, "by id"]));
    refused(f.invoke(f.repo, alice, ["send", "Bob Title", "by title"]));
    refused(f.invoke(f.repo, alice, ["reply", second.id, "reply to withdrawn"]));
    refused(f.invoke(f.repo, carol, ["reply", toCarol.id, "reply to withdrawn"]));

    assert.deepEqual(f.inbox(f.repo, alice), [first, second]);
    assert.deepEqual(f.inbox(f.repo, alice, "--after", first.id), [second]);
    assert.deepEqual(f.inbox(f.repo, carol), [toCarol]);
    assert.deepEqual(f.inbox(f.linked, bob.token), [toBob]);
    assert.deepEqual(f.inbox(f.linked, bob.token, "--after", toBob.id), []);

    const raced = titled(f, f.repo, "Raced", "opencode", "Raced Title", "raced");
    const settled = await Promise.allSettled([
      exec(bin, [...prefix, "send", raced.id, "race message"], f.opts(f.repo, alice)),
      exec(bin, [...prefix, "withdraw"], f.opts(f.repo, raced.token)),
    ]);
    const delivered = f.inbox(f.repo, raced.token);
    if (settled[0].status === "fulfilled") {
      assert.deepEqual(delivered, [JSON.parse(settled[0].value.stdout.trim())]);
    } else {
      assert.deepEqual(delivered, []);
    }
    refused(f.invoke(f.repo, alice, ["send", raced.id, "after race"]));
  });

  const v01 = process.env.PROJECT_COMMS_V01_BIN;
  test("Rust migrate skips v2 creation when the current project has no v0.1 rows", { skip: v01 ? false : "PROJECT_COMMS_V01_BIN is not set" }, (t) => {
    const f = fixture(t);
    const old = spawnSync(v01, ["join", "--name", "Other Only"], { ...f.opts(f.other), timeout: 10_000 });
    assert.equal(old.status, 0, old.stderr || String(old.error));
    assert.deepEqual(JSON.parse(f.output(f.repo, null, "migrate")), { peers: 0, messages: 0 });
    assert.equal(existsSync(join(f.state, "project-comms", "comms-v2.db")), false);
  });

  test("Rust migrates only the current v0.1 project into a fresh v2 store", { skip: v01 ? false : "PROJECT_COMMS_V01_BIN is not set" }, (t) => {
    const f = fixture(t);
    const old = (cwd, token, ...args) => {
      const result = spawnSync(v01, args, { ...f.opts(cwd, token), timeout: 10_000 });
      assert.equal(result.status, 0, result.stderr || String(result.error));
      return result.stdout.trim();
    };
    const id = (cwd, token) => JSON.parse(old(cwd, token, "peers")).find((peer) => peer.self).id;
    const alice = old(f.repo, null, "join", "--name", "Old Alice");
    const bob = old(f.linked, null, "join", "--name", "Old Bob");
    const other = old(f.other, null, "join", "--name", "Old Other");
    const otherTwo = old(f.other, null, "join", "--name", "Old Other Two");
    const aliceId = id(f.repo, alice);
    const bobId = id(f.linked, bob);
    const otherId = id(f.other, other);
    const otherTwoId = id(f.other, otherTwo);

    const one = JSON.parse(old(f.repo, alice, "send", "--to", bobId, "--text", "thread one"));
    const reply = JSON.parse(old(f.linked, bob, "send", "--to", aliceId, "--text", "thread reply", "--reply-to", one.id));
    const two = JSON.parse(old(f.repo, alice, "send", "--to", bobId, "--text", "thread two"));
    const elsewhere = JSON.parse(old(f.other, other, "send", "--to", otherTwoId, "--text", "other project"));
    const node = spawnSync(process.execPath, [reference, "join", "--name", "Node Legacy"], f.opts(f.repo));
    assert.equal(node.status, 0, node.stderr);
    assert.ok(node.stdout.trim());

    const stateDir = join(f.state, "project-comms");
    const sourceFiles = () => Object.fromEntries(
      readdirSync(stateDir)
        .filter((name) => name.startsWith("comms-v1.db") && !name.endsWith("-shm"))
        .map((name) => [name, readFileSync(join(stateDir, name))]),
    );
    const nodeFiles = () => Object.fromEntries(
      readdirSync(stateDir)
        .filter((name) => name.startsWith("comms.db") && !name.endsWith("-shm"))
        .map((name) => [name, readFileSync(join(stateDir, name))]),
    );

    // Keep a WAL connection open so the source snapshot includes a live WAL.
    const keeper = new DatabaseSync(join(stateDir, "comms-v1.db"));
    let keeperOpen = true;
    t.after(() => {
      if (!keeperOpen) return;
      try {
        keeper.close();
      } catch {
        // The fixture cleanup may already have removed the database paths.
      }
    });
    keeper.exec("BEGIN IMMEDIATE");
    try {
      keeper.prepare("UPDATE peers SET activity = COALESCE(activity, 'seed') WHERE id = ?1").run(aliceId);
      keeper.exec("COMMIT");
    } catch (error) {
      keeper.exec("ROLLBACK");
      throw error;
    }
    const v1Before = sourceFiles();
    const nodeBefore = nodeFiles();
    assert.ok(Object.hasOwn(v1Before, "comms-v1.db"), "v0.1 database is missing");
    assert.ok(Object.hasOwn(v1Before, "comms-v1.db-wal"), "v0.1 source WAL is missing");

    const v2Path = join(stateDir, "comms-v2.db");
    const counts = () => {
      const database = new DatabaseSync(v2Path, { readOnly: true });
      try {
        return {
          peers: database.prepare("SELECT COUNT(*) AS n FROM peers").get().n,
          messages: database.prepare("SELECT COUNT(*) AS n FROM messages").get().n,
        };
      } finally {
        database.close();
      }
    };

    const unimported = refused(f.invoke(f.repo, alice, ["peers"]));
    assert.match(unimported.stderr, /session|token/i);
    assert.ok(existsSync(v2Path), "v2 store was not created");
    assert.deepEqual(counts(), { peers: 0, messages: 0 });
    assert.deepEqual(sourceFiles(), v1Before);
    assert.deepEqual(nodeFiles(), nodeBefore);

    assert.deepEqual(JSON.parse(f.output(f.repo, null, "migrate")), { peers: 2, messages: 3 });
    assert.deepEqual(sourceFiles(), v1Before);
    assert.deepEqual(nodeFiles(), nodeBefore);

    const version = new DatabaseSync(v2Path, { readOnly: true });
    try {
      assert.equal(version.prepare("PRAGMA user_version").get().user_version, 2);
    } finally {
      version.close();
    }
    assert.deepEqual(counts(), { peers: 2, messages: 3 });

    assert.deepEqual(f.peers(f.repo, alice).map((peer) => peer.id).sort(), [aliceId, bobId].sort());
    assert.equal(f.peers(f.repo, alice).find((peer) => peer.id === aliceId).activity, "seed");
    assert.deepEqual(f.inbox(f.linked, bob), [one, two]);
    assert.deepEqual(f.inbox(f.repo, alice), [reply]);
    assert.deepEqual(f.inbox(f.linked, bob, "--after", one.id), [two]);
    assert.deepEqual(f.inbox(f.repo, alice, "--after", reply.id), []);
    const migratedReply = JSON.parse(f.output(f.repo, alice, "reply", reply.id, "migrated reply"));
    assert.deepEqual(
      { ...migratedReply, id: "", createdAt: 0 },
      { id: "", from: aliceId, to: bobId, text: "migrated reply", replyTo: reply.id, createdAt: 0 },
    );

    assert.notEqual(f.invoke(f.other, other, ["peers"]).status, 0);
    assert.deepEqual(JSON.parse(f.output(f.other, null, "migrate")), { peers: 2, messages: 1 });
    assert.deepEqual(f.peers(f.other, other).map((peer) => peer.id).sort(), [otherId, otherTwoId].sort());
    assert.deepEqual(f.inbox(f.other, otherTwo), [elsewhere]);
    assert.deepEqual(f.inbox(f.linked, bob), [one, two, migratedReply]);
    assert.deepEqual(counts(), { peers: 4, messages: 5 });
    assert.deepEqual(sourceFiles(), v1Before);

    const later = f.json(f.repo, alice, ["send", bobId, "after import"]);
    const nonempty = refused(f.invoke(f.repo, null, ["migrate"]));
    assert.equal(nonempty.stdout, "");
    assert.deepEqual(f.inbox(f.linked, bob), [one, two, migratedReply, later]);
    assert.deepEqual(f.inbox(f.other, otherTwo), [elsewhere]);
    assert.deepEqual(counts(), { peers: 4, messages: 6 });
    assert.deepEqual(sourceFiles(), v1Before);
    assert.deepEqual(nodeFiles(), nodeBefore);
    keeperOpen = false;
    keeper.close();
  });

  test("Rust migrate refuses a broken v0.1 reply direction before creating v2", { skip: v01 ? false : "PROJECT_COMMS_V01_BIN is not set" }, (t) => {
    const f = fixture(t);
    const old = (cwd, token, ...args) => {
      const result = spawnSync(v01, args, { ...f.opts(cwd, token), timeout: 10_000 });
      assert.equal(result.status, 0, result.stderr || String(result.error));
      return result.stdout.trim();
    };
    const alice = old(f.repo, null, "join", "--name", "Direction Alice");
    const bob = old(f.linked, null, "join", "--name", "Direction Bob");
    const aliceId = JSON.parse(old(f.repo, alice, "peers")).find((peer) => peer.self).id;
    const bobId = JSON.parse(old(f.linked, bob, "peers")).find((peer) => peer.self).id;
    const root = JSON.parse(old(f.repo, alice, "send", "--to", bobId, "--text", "direction root"));

    const stateDir = join(f.state, "project-comms");
    const v1Path = join(stateDir, "comms-v1.db");
    const source = new DatabaseSync(v1Path);
    try {
      const project = source.prepare("SELECT project FROM messages WHERE id = ?1").get(root.id).project;
      // Alice sent the root; she never received it, so this reply direction is invalid.
      source.prepare(`INSERT INTO messages (id, project, sender, recipient, text, reply_to, created_at)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)`)
        .run("m_broken_direction", project, aliceId, bobId, "invalid reply", root.id, Date.now());
    } finally {
      source.close();
    }
    const before = readFileSync(v1Path);
    const refused = f.invoke(f.repo, null, ["migrate"]);
    assert.notEqual(refused.status, 0);
    assert.equal(refused.stdout, "");
    assert.ok(refused.stderr);
    assert.deepEqual(readFileSync(v1Path), before);
    assert.equal(existsSync(join(stateDir, "comms-v2.db")), false);
  });

  test("Rust rolls back a failed v0.1 import without partial rows", { skip: v01 ? false : "PROJECT_COMMS_V01_BIN is not set" }, (t) => {
    const f = fixture(t);
    const old = (cwd, token, ...args) => {
      const result = spawnSync(v01, args, { ...f.opts(cwd, token), timeout: 10_000 });
      assert.equal(result.status, 0, result.stderr || String(result.error));
      return result.stdout.trim();
    };
    const alice = old(f.repo, null, "join", "--name", "Rollback Alice");
    const bob = old(f.linked, null, "join", "--name", "Rollback Bob");
    const aliceId = JSON.parse(old(f.repo, alice, "peers")).find((peer) => peer.self).id;
    const bobId = JSON.parse(old(f.linked, bob, "peers")).find((peer) => peer.self).id;
    old(f.repo, alice, "send", "--to", bobId, "--text", "rollback seed");

    const stateDir = join(f.state, "project-comms");
    const v1Path = join(stateDir, "comms-v1.db");
    const source = new DatabaseSync(v1Path);
    try {
      const first = source.prepare("SELECT project, sender, recipient FROM messages LIMIT 1").get();
      assert.ok(first);
      // Fault injection: a text value that is not UTF-8. A real v0.1 app
      // cannot produce it, but a raw file can. The import decodes message text
      // only while copying inside the destination transaction.
      source.prepare(`INSERT INTO messages (id, project, sender, recipient, text, reply_to, created_at)
        VALUES (?1, ?2, ?3, ?4, CAST(x'ff' AS TEXT), NULL, ?5)`)
        .run("m_invalid_utf8", first.project, aliceId, bobId, Date.now());
    } finally {
      source.close();
    }
    const sourceBefore = readFileSync(v1Path);
    const failed = f.invoke(f.repo, null, ["migrate"]);
    assert.notEqual(failed.status, 0);
    assert.equal(failed.stdout, "");
    assert.ok(failed.stderr);
    assert.deepEqual(readFileSync(v1Path), sourceBefore);

    const v2Path = join(stateDir, "comms-v2.db");
    assert.ok(existsSync(v2Path), "failed import did not reach the destination store");
    const database = new DatabaseSync(v2Path, { readOnly: true });
    try {
      for (const table of ["peers", "messages"]) {
        const exists = database.prepare(
          "SELECT 1 AS present FROM sqlite_schema WHERE type = 'table' AND name = ?1",
        ).get(table);
        assert.ok(exists, `${table} table is missing`);
        assert.equal(database.prepare(`SELECT COUNT(*) AS n FROM ${table}`).get().n, 0, table);
      }
    } finally {
      database.close();
    }
  });
}
