// Behavior regressions for the OpenCode plugin adapter, run with the fake CLI
// below and a throwaway XDG state directory. No live sessions, sockets, or
// network are used.
//
// Run from the repository root with Node 24:
//   node --test test/plugin.test.mjs
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";

const pluginUrl = pathToFileURL(join(import.meta.dirname, "..", "plugin", "project-comms.ts")).href;
const EIGHT_DAYS_MS = 8 * 24 * 60 * 60 * 1000;

// Stands in for the CLI: every command is a separate process, as in production.
const FAKE_CLI = `#!/bin/sh
set -u
case "\${1:-}" in
  join)
    printf 'tok-%s-%s\\n' "$$" "$(date +%s%N)"
    ;;
  peers)
    printf '[{"id":"p_self","name":"%s","self":true}]\\n' "\${PEER_NAME:-Peer}"
    ;;
  inbox)
    if [ -n "\${INBOX_OLD:-}" ]; then
      printf '{"id":"%s","text":"old peer history"}\\n' "\${INBOX_OLD}"
    fi
    printf '{"id":"m_%s","text":"hello"}\\n' "\${INBOX_ID:-one}"
    ;;
  withdraw)
    if [ "\${FAIL_WITHDRAW:-0}" = 1 ]; then
      printf 'withdraw failed\\n' >&2
      exit 1
    fi
    printf '{"withdrawn":true}\\n'
    ;;
  activity)
    printf '{"activity":null}\\n'
    ;;
  *)
    printf 'unexpected command: %s\\n' "$*" >&2
    exit 2
    ;;
esac
`;

function fixture(t) {
  const home = mkdtempSync(join(tmpdir(), "plugin-test-"));
  t.after(() => rmSync(home, { force: true, recursive: true }));
  const repo = join(home, "repo");
  mkdirSync(repo);
  const git = spawnSync("git", ["init", "-q", "-b", "main", repo], { encoding: "utf8" });
  assert.equal(git.status, 0, git.stderr || String(git.error));
  const bin = join(home, "project-comms");
  writeFileSync(bin, FAKE_CLI);
  chmodSync(bin, 0o755);
  return { home, repo, state: join(home, "state"), bin, tokenDir: join(home, "state", "opencode-project-comms") };
}

// Runs adapter code in a fresh Node process so module-level caches (prune-once,
// in-memory credentials) never leak between scenarios. Returns the last JSON line.
function runChild(code, env) {
  const result = spawnSync(process.execPath, ["--input-type=module", "-e", code], {
    cwd: env.repo,
    env: {
      PATH: process.env.PATH,
      HOME: env.home,
      XDG_STATE_HOME: env.state,
      PROJECT_COMMS_BIN: env.bin,
      PEER_NAME: env.peerName ?? "Peer",
      FAIL_WITHDRAW: env.failWithdraw ? "1" : "0",
      INBOX_ID: env.inboxId ?? "one",
      INBOX_OLD: env.inboxOld ?? "",
      NODE_NO_WARNINGS: "1",
      LANG: "C",
    },
    encoding: "utf8",
    timeout: 20_000,
  });
  assert.equal(result.status, 0, `child failed: ${result.stderr || String(result.error)}`);
  return JSON.parse(result.stdout.trim().split("\n").at(-1));
}

test("a hard-linked token file is refused without being truncated", (t) => {
  const f = fixture(t);
  const out = runChild(
    `
import { linkSync, readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { runProjectComms } from ${JSON.stringify(pluginUrl)};

const options = { sessionId: "ses_integrity" };
await runProjectComms(process.cwd(), { action: "join", name: "First" }, options);
const dir = join(process.env.XDG_STATE_HOME, "opencode-project-comms");
const tokenFile = join(dir, readdirSync(dir).find((entry) => entry.startsWith("token-")));
const backup = tokenFile + ".backup";
linkSync(tokenFile, backup);
const original = "tok-original\\n";
writeFileSync(tokenFile, original);
let failed = false;
try {
  await runProjectComms(process.cwd(), { action: "join", name: "Second" }, options);
} catch {
  failed = true;
}
process.stdout.write(JSON.stringify({
  failed,
  token: readFileSync(tokenFile, "utf8"),
  backup: readFileSync(backup, "utf8"),
  mode: statSync(tokenFile).mode & 0o777,
}) + "\\n");
`,
    { ...f, peerName: "First" },
  );
  assert.equal(out.failed, true, "enrollment should refuse a hard-linked token file");
  assert.equal(out.token, "tok-original\n", "the token file was truncated");
  assert.equal(out.backup, "tok-original\n", "the hard-linked backup was truncated");
  assert.equal(out.mode, 0o600);
});

// Enrolls one session, saves a cursor, then ages every file past the token TTL.
function staleFixture(t) {
  const f = fixture(t);
  const out = runChild(
    `
import { readdirSync } from "node:fs";
import { runProjectComms } from ${JSON.stringify(pluginUrl)};

const options = { sessionId: "ses_stale" };
await runProjectComms(process.cwd(), { action: "join", name: "Stale" }, options);
await runProjectComms(process.cwd(), { action: "inbox" }, options);
const dir = process.env.XDG_STATE_HOME + "/opencode-project-comms";
process.stdout.write(JSON.stringify({ files: readdirSync(dir) }) + "\\n");
`,
    f,
  );
  const stale = out.files.filter((name) => /^(token|cwd|cursor)-/.test(name));
  assert.ok(stale.some((name) => name.startsWith("token-")), "token file missing");
  assert.ok(stale.some((name) => name.startsWith("cwd-")), "cwd file missing");
  assert.ok(stale.some((name) => name.startsWith("cursor-")), "cursor file missing");
  const before = new Map(stale.map((name) => [name, readFileSync(join(f.tokenDir, name))]));
  const old = new Date(Date.now() - EIGHT_DAYS_MS);
  for (const name of readdirSync(f.tokenDir)) utimesSync(join(f.tokenDir, name), old, old);
  return { ...f, stale, before };
}

// A fresh process enrolls another session, which triggers one stale prune.
const TRIGGER = `
import { runProjectComms } from ${JSON.stringify(pluginUrl)};

try {
  await runProjectComms(process.cwd(), { action: "join", name: "Fresh" }, { sessionId: "ses_fresh" });
  process.stdout.write(JSON.stringify({ error: null }) + "\\n");
} catch (error) {
  process.stdout.write(JSON.stringify({ error: String(error?.message ?? error) }) + "\\n");
}
`;

test("stale pruning retains token, cwd and cursor when withdrawal fails", (t) => {
  const f = staleFixture(t);
  const out = runChild(TRIGGER, { ...f, failWithdraw: true });
  assert.equal(out.error, null, "prune failures must not break enrollment");
  for (const name of f.stale) {
    assert.ok(existsSync(join(f.tokenDir, name)), `${name} was removed`);
    assert.deepEqual(readFileSync(join(f.tokenDir, name)), f.before.get(name), `${name} changed`);
  }
});

test("stale pruning retains token and cursor when the saved cwd is unavailable", (t) => {
  const f = staleFixture(t);
  const cwdFile = f.stale.find((name) => name.startsWith("cwd-"));
  rmSync(join(f.tokenDir, cwdFile));
  runChild(TRIGGER, f);
  for (const name of f.stale.filter((entry) => !entry.startsWith("cwd-"))) {
    assert.ok(existsSync(join(f.tokenDir, name)), `${name} was removed`);
    assert.deepEqual(readFileSync(join(f.tokenDir, name)), f.before.get(name), `${name} changed`);
  }
});

test("stale pruning removes token, cwd and cursor only after withdrawal succeeds", (t) => {
  const f = staleFixture(t);
  runChild(TRIGGER, f);
  for (const name of f.stale) {
    assert.equal(existsSync(join(f.tokenDir, name)), false, `${name} was retained`);
  }
});

test("a filtered inbox read shows only the validated message and keeps the cursor", (t) => {
  const f = fixture(t);
  const out = runChild(
    `
import { existsSync, readdirSync } from "node:fs";
import { runProjectComms } from ${JSON.stringify(pluginUrl)};

const options = { sessionId: "ses_inbox_filter" };
await runProjectComms(process.cwd(), { action: "join", name: "Reader" }, options);
const filtered = await runProjectComms(process.cwd(), { action: "inbox", messageId: "m_target" }, options);
const missing = await runProjectComms(process.cwd(), { action: "inbox", messageId: "m_absent" }, options);
let rejected = false;
try {
  await runProjectComms(process.cwd(), { action: "inbox", messageId: "not an id" }, options);
} catch {
  rejected = true;
}
const dir = process.env.XDG_STATE_HOME + "/opencode-project-comms";
process.stdout.write(JSON.stringify({
  filtered,
  missing,
  rejected,
  cursor: readdirSync(dir).some((entry) => entry.startsWith("cursor-")),
}) + "\\n");
`,
    { ...f, inboxId: "target", inboxOld: "m_old" },
  );
  assert.match(out.filtered, /m_target/);
  assert.doesNotMatch(out.filtered, /m_old|old peer history/, "old inbox history leaked");
  assert.equal(out.missing, "No matching message.");
  assert.equal(out.rejected, true);
  assert.equal(out.cursor, false, "a filtered read must not advance the cursor");
});
