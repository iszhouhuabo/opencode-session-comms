// Private local state for project-comms: Git project discovery, sessions,
// and a SQLite message store. Node 24 stdlib only.

import { spawnSync } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';

export const PAGE_SIZE = 200;

const MAX_NAME_LENGTH = 64;
const MAX_ACTIVITY_BYTES = 1024;
const MAX_TEXT_BYTES = 16 * 1024;
const MAX_ID_LENGTH = 256;
const MAX_TOKEN_LENGTH = 256;
const SETUP_TIMEOUT_MS = 10_000;

const SCHEMA = `
CREATE TABLE IF NOT EXISTS peers (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL,
  name TEXT NOT NULL,
  worktree TEXT NOT NULL,
  token_hash TEXT NOT NULL UNIQUE,
  activity TEXT,
  created_at INTEGER NOT NULL,
  last_seen_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS peers_by_project ON peers(project, created_at);
CREATE TABLE IF NOT EXISTS messages (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  project TEXT NOT NULL,
  sender TEXT NOT NULL,
  recipient TEXT NOT NULL,
  text TEXT NOT NULL,
  reply_to TEXT,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_by_recipient ON messages(project, recipient, seq);
`;

export class CommsError extends Error {
  constructor(message, kind = 'error') {
    super(message);
    this.name = 'CommsError';
    this.kind = kind;
  }
}

export function usageError(message) {
  return new CommsError(message, 'usage');
}

function formatMode(mode) {
  return `0${(mode & 0o777).toString(8).padStart(3, '0')}`;
}

function currentUid() {
  const uid = process.getuid?.();
  if (typeof uid !== 'number') {
    throw new CommsError('unsupported platform: a POSIX user account is required');
  }
  return uid;
}

function ownedByProcess(stat, uid, label) {
  if (stat.uid !== uid) {
    throw new CommsError(`${label} is owned by another user; refusing to use it`);
  }
}

function assertPrivateDirectory(stat, uid, label) {
  if (stat.isSymbolicLink()) {
    throw new CommsError(`${label} is a symbolic link; refusing to use it`);
  }
  if (!stat.isDirectory()) {
    throw new CommsError(`${label} is not a directory; refusing to use it`);
  }
  ownedByProcess(stat, uid, label);
  if ((stat.mode & 0o077) !== 0) {
    throw new CommsError(
      `${label} permissions are too open (${formatMode(stat.mode)}); refusing to change them`,
    );
  }
}

function assertPrivateFile(stat, uid, label) {
  if (stat.isSymbolicLink()) {
    throw new CommsError(`${label} is a symbolic link; refusing to use it`);
  }
  if (!stat.isFile()) {
    throw new CommsError(`${label} is not a regular file; refusing to use it`);
  }
  ownedByProcess(stat, uid, label);
  if ((stat.mode & 0o077) !== 0) {
    throw new CommsError(
      `${label} permissions are too open (${formatMode(stat.mode)}); refusing to change them`,
    );
  }
}

function inspectExisting(file, uid, label) {
  let stat;
  try {
    stat = fs.lstatSync(file);
  } catch (err) {
    if (err.code === 'ENOENT') return false;
    throw new CommsError(`cannot inspect ${label}: ${err.message}`);
  }
  assertPrivateFile(stat, uid, label);
  return true;
}

function openDatabaseFile(file) {
  // O_NOFOLLOW makes a symlink swap fail closed instead of following it. The
  // remaining check/open window is inside the OS account trust boundary.
  const flags =
    fs.constants.O_RDWR | fs.constants.O_CREAT | (fs.constants.O_NOFOLLOW ?? 0);
  let fd;
  try {
    fd = fs.openSync(file, flags, 0o600);
  } catch (err) {
    if (err.code === 'ELOOP') {
      throw new CommsError('state database is a symbolic link; refusing to use it');
    }
    throw new CommsError(`cannot open state database: ${err.message}`);
  }
  try {
    assertPrivateFile(fs.fstatSync(fd), currentUid(), 'state database');
  } finally {
    fs.closeSync(fd);
  }
}

function sleepSync(ms) {
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
}

function setupDatabase(db, file) {
  db.exec('PRAGMA busy_timeout = 10000; PRAGMA synchronous = NORMAL; PRAGMA temp_store = MEMORY;');

  let isWal = false;
  let hasTables = false;
  try {
    const fd = fs.openSync(file, fs.constants.O_RDONLY | (fs.constants.O_NOFOLLOW ?? 0));
    const buf = Buffer.alloc(20);
    let n = 0;
    try {
      n = fs.readSync(fd, buf, 0, 20, 0);
    } finally {
      fs.closeSync(fd);
    }
    if (
      n >= 20 &&
      buf.subarray(0, 16).equals(Buffer.from('SQLite format 3\0')) &&
      buf[18] === 2 &&
      buf[19] === 2
    ) {
      isWal = true;
    }
  } catch {}

  if (isWal) {
    try {
      const res = db.prepare("SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages'").get();
      if (res) {
        hasTables = true;
      }
    } catch {}
  }

  if (!isWal || !hasTables) {
    const deadline = Date.now() + SETUP_TIMEOUT_MS;
    // Concurrent first opens can race the journal-mode switch; retry while busy.
    for (;;) {
      try {
        db.exec('PRAGMA journal_mode = WAL');
        break;
      } catch (err) {
        if (!/locked|busy/i.test(err.message) || Date.now() >= deadline) throw err;
        sleepSync(25);
      }
    }
    db.exec(SCHEMA);
  }
}

export function stateDirectory() {
  const configured = process.env.XDG_STATE_HOME;
  let base;
  if (typeof configured === 'string' && configured.length > 0) {
    if (!path.isAbsolute(configured)) {
      throw new CommsError('XDG_STATE_HOME must be an absolute path');
    }
    base = configured;
  } else {
    const home = os.homedir();
    if (!path.isAbsolute(home)) {
      throw new CommsError('home directory is not absolute');
    }
    base = path.join(home, '.local', 'state');
  }
  return path.join(base, 'project-comms');
}

export function openStateDatabase() {
  const uid = currentUid();
  process.umask(0o077);

  const dir = stateDirectory();
  try {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
  } catch (err) {
    throw new CommsError(`cannot create state directory: ${err.message}`);
  }
  let dirStat;
  try {
    dirStat = fs.lstatSync(dir);
  } catch (err) {
    throw new CommsError(`cannot inspect state directory: ${err.message}`);
  }
  assertPrivateDirectory(dirStat, uid, 'state directory');

  const file = path.join(dir, 'comms.db');
  // Reject unsuitable pre-existing files before SQLite can follow or adopt them.
  inspectExisting(file, uid, 'state database');
  inspectExisting(`${file}-wal`, uid, 'state database WAL');
  inspectExisting(`${file}-shm`, uid, 'state database SHM');
  openDatabaseFile(file);

  let db;
  try {
    db = new DatabaseSync(file);
  } catch (err) {
    throw new CommsError(`cannot open state database: ${err.message}`);
  }
  try {
    setupDatabase(db, file);
    // SQLite creates sidecars with the process umask; verify rather than chmod.
    inspectExisting(`${file}-wal`, uid, 'state database WAL');
    inspectExisting(`${file}-shm`, uid, 'state database SHM');
  } catch (err) {
    db.close();
    if (err instanceof CommsError) throw err;
    throw new CommsError(`cannot initialize state database: ${err.message}`);
  }
  return db;
}

export function resolveProject(cwd = process.cwd()) {
  // Never inherit Git or project comms overrides; discovery starts at cwd.
  const env = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (!key.startsWith('GIT_') && key !== 'PROJECT_COMMS_SESSION' && key !== 'PROJECT_COMMS_TOKEN_FILE') {
      env[key] = value;
    }
  }
  env.GIT_TERMINAL_PROMPT = '0';
  env.GIT_OPTIONAL_LOCKS = '0';

  // Fast pure-Node Git project resolution
  function fallbackGit() {
    const result = spawnSync(
      'git',
      ['rev-parse', '--path-format=absolute', '--show-toplevel', '--git-common-dir'],
      { cwd, env, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], shell: false },
    );
    if (result.error) {
      throw new CommsError(`cannot run git: ${result.error.message}`);
    }
    if (result.status !== 0) {
      const detail = (result.stderr ?? '').trim().split('\n')[0]?.slice(0, 300);
      throw new CommsError(
        `not inside a Git working tree${detail ? `: ${detail}` : ''}`,
      );
    }
    const lines = (result.stdout ?? '').split('\n').filter((line) => line.length > 0);
    if (lines.length !== 2) {
      throw new CommsError('unexpected git rev-parse output; cannot resolve project');
    }
    let worktree;
    let project;
    try {
      worktree = fs.realpathSync(lines[0]);
      project = fs.realpathSync(lines[1]);
    } catch (err) {
      throw new CommsError(`cannot resolve project paths: ${err.message}`);
    }
    return { project, worktree };
  }

  let curr = path.resolve(cwd);
  const root = path.parse(curr).root;
  let dotGitPath = null;

  while (true) {
    const candidate = path.join(curr, '.git');
    let stat;
    try {
      stat = fs.lstatSync(candidate);
    } catch {
      // doesn't exist or unreadable
    }

    if (stat) {
      if (stat.isSymbolicLink() || curr === root) {
        // Fall back to git rev-parse if symlink or root
        dotGitPath = null;
        break;
      }
      dotGitPath = candidate;
      break;
    }

    if (curr === root) break;
    const parent = path.dirname(curr);
    if (parent === curr) break;
    curr = parent;
  }

  if (dotGitPath) {
    try {
      const stat = fs.lstatSync(dotGitPath);
      // Check if cwd is .git itself or inside .git
      const rel = path.relative(dotGitPath, path.resolve(cwd));
      if (rel === '' || (!rel.startsWith('..') && !path.isAbsolute(rel))) {
        return fallbackGit();
      }

      const readSmallFile = (filePath) => {
        const s = fs.statSync(filePath);
        if (!s.isFile() || s.size > 8192) return null;
        return fs.readFileSync(filePath, 'utf8');
      };

      if (stat.isDirectory()) {
        const headPath = path.join(dotGitPath, 'HEAD');
        const objectsPath = path.join(dotGitPath, 'objects');
        const commondirPath = path.join(dotGitPath, 'commondir');

        let hasHead = false;
        try {
          hasHead = fs.statSync(headPath).isFile();
        } catch {}

        let hasObjects = false;
        try {
          hasObjects = fs.statSync(objectsPath).isDirectory();
        } catch {}

        let hasCommondir = false;
        try {
          hasCommondir = fs.statSync(commondirPath).isFile();
        } catch {}

        if (hasHead && (hasObjects || hasCommondir)) {
          let projectTarget = dotGitPath;
          if (hasCommondir) {
            const raw = readSmallFile(commondirPath);
            if (raw === null) return fallbackGit();
            const cdVal = raw.trim();
            if (!cdVal) return fallbackGit();
            projectTarget = path.resolve(dotGitPath, cdVal);
          }
          const worktree = fs.realpathSync(curr);
          const project = fs.realpathSync(projectTarget);
          return { project, worktree };
        }
      } else if (stat.isFile()) {
        // Worktree .git file
        const content = readSmallFile(dotGitPath);
        if (content === null) return fallbackGit();
        const firstLine = content.split('\n')[0].trim();
        if (firstLine.startsWith('gitdir:')) {
          const target = firstLine.slice(7).trim();
          if (!target) return fallbackGit();
          const resolvedTarget = path.resolve(path.dirname(dotGitPath), target);
          const targetHead = path.join(resolvedTarget, 'HEAD');
          const targetCommondir = path.join(resolvedTarget, 'commondir');

          let hasTargetHead = false;
          try {
            hasTargetHead = fs.statSync(targetHead).isFile();
          } catch {}

          let hasTargetCommondir = false;
          try {
            hasTargetCommondir = fs.statSync(targetCommondir).isFile();
          } catch {}

          let finalProjectTarget = resolvedTarget;
          if (hasTargetCommondir) {
            const raw = readSmallFile(targetCommondir);
            if (raw === null) return fallbackGit();
            const cdVal = raw.trim();
            if (!cdVal) return fallbackGit();
            finalProjectTarget = path.resolve(resolvedTarget, cdVal);
          }

          if (hasTargetHead) {
            const worktree = fs.realpathSync(curr);
            const project = fs.realpathSync(finalProjectTarget);
            return { project, worktree };
          }
        }
      }
    } catch {
      // fall through to git rev-parse
    }
  }

  return fallbackGit();
}

function hashToken(token) {
  return createHash('sha256').update(token, 'utf8').digest('hex');
}

function requireToken(token) {
  if (
    typeof token !== 'string' ||
    token.length < 16 ||
    token.length > MAX_TOKEN_LENGTH
  ) {
    throw new CommsError('invalid session token');
  }
  return token;
}

function requireId(value) {
  if (typeof value !== 'string' || value.length === 0 || value.length > MAX_ID_LENGTH) {
    throw new CommsError('invalid peer or message id');
  }
  return value;
}

function newId(prefix) {
  return `${prefix}_${randomBytes(16).toString('base64url')}`;
}

function normalizeName(name) {
  if (typeof name !== 'string') throw usageError('--name requires a value');
  const trimmed = name.trim();
  if (trimmed.length === 0) throw usageError('--name must not be empty');
  if (trimmed.length > MAX_NAME_LENGTH) {
    throw usageError(`--name is too long (max ${MAX_NAME_LENGTH} characters)`);
  }
  return trimmed;
}

function normalizeActivity(text) {
  if (typeof text !== 'string') throw usageError('--text requires a value');
  if (Buffer.byteLength(text, 'utf8') > MAX_ACTIVITY_BYTES) {
    throw usageError(`--text is too long (max ${MAX_ACTIVITY_BYTES} bytes)`);
  }
  return text === '' ? null : text;
}

function normalizeMessageText(text) {
  if (typeof text !== 'string') throw usageError('--text requires a value');
  const bytes = Buffer.byteLength(text, 'utf8');
  if (bytes === 0) throw usageError('message text must not be empty');
  if (bytes > MAX_TEXT_BYTES) {
    throw usageError(`message text is too long (max ${MAX_TEXT_BYTES} bytes)`);
  }
  return text;
}

export function createSession(db, { project, worktree, name }) {
  const peerName = normalizeName(name);
  const now = Date.now();
  const id = newId('p');
  const token = randomBytes(32).toString('base64url');
  db.prepare(
    `INSERT INTO peers
       (id, project, name, worktree, token_hash, activity, created_at, last_seen_at)
     VALUES (?, ?, ?, ?, ?, NULL, ?, ?)`,
  ).run(id, project, peerName, worktree, hashToken(token), now, now);
  return { id, token };
}

export function authenticate(db, token, project) {
  const value = requireToken(token);
  const row = db
    .prepare(
      `SELECT id, project, name, worktree, activity, last_seen_at
         FROM peers WHERE token_hash = ?`,
    )
    .get(hashToken(value));
  if (!row) throw new CommsError('invalid session token');
  if (row.project !== project) {
    throw new CommsError('session belongs to a different Git project; run join here');
  }
  return { ...row, last_seen_at: row.last_seen_at };
}

export function peerView(row, selfId) {
  return {
    id: row.id,
    name: row.name,
    worktree: row.worktree,
    activity: row.activity ?? null,
    lastSeenAt: row.last_seen_at,
    self: row.id === selfId,
  };
}

export function listPeers(db, project) {
  return db
    .prepare(
      `SELECT id, name, worktree, activity, last_seen_at
         FROM peers WHERE project = ? ORDER BY created_at ASC, rowid ASC`,
    )
    .all(project);
}

export function getPeer(db, project, id) {
  const value = requireId(id);
  const row = db
    .prepare(
      `SELECT id, name, worktree, activity, last_seen_at
         FROM peers WHERE id = ? AND project = ?`,
    )
    .get(value, project);
  if (!row) throw new CommsError(`peer not found in this project: ${value}`);
  return row;
}

export function setActivity(db, peerId, text) {
  const value = normalizeActivity(text);
  const now = Date.now();
  db.prepare('UPDATE peers SET activity = ?, last_seen_at = ? WHERE id = ?').run(
    value,
    now,
    peerId,
  );
}

function getMessageRow(db, project, id) {
  const value = requireId(id);
  return (
    db
      .prepare(
        `SELECT seq, id, project, sender, recipient, text, reply_to, created_at
           FROM messages WHERE id = ? AND project = ?`,
      )
      .get(value, project) ?? null
  );
}

export function getReceivedMessage(db, project, recipient, id) {
  const row = getMessageRow(db, project, id);
  if (!row || row.recipient !== recipient) return null;
  return row;
}

export function messagesAfter(db, project, recipient, afterSeq, limit) {
  return db
    .prepare(
      `SELECT seq, id, sender, recipient, text, reply_to, created_at
         FROM messages
        WHERE project = ? AND recipient = ? AND seq > ?
        ORDER BY seq ASC LIMIT ?`,
    )
    .all(project, recipient, afterSeq, limit);
}

export function publicMessage(row) {
  return {
    id: row.id,
    from: row.sender,
    to: row.recipient,
    text: row.text,
    replyTo: row.reply_to ?? null,
    createdAt: row.created_at,
  };
}

export function storeMessage(db, { project, from, to, text, replyTo }) {
  const body = normalizeMessageText(text);
  const recipient = getPeer(db, project, to);
  let reply = null;
  if (replyTo !== null && replyTo !== undefined) {
    const target = getMessageRow(db, project, replyTo);
    if (!target) throw new CommsError('reply target not found in this project');
    if (target.recipient !== from || target.sender !== to) {
      throw new CommsError('a reply must target a message received from the selected peer');
    }
    reply = target.id;
  }
  const now = Date.now();
  const id = newId('m');
  db.prepare(
    `INSERT INTO messages
       (id, project, sender, recipient, text, reply_to, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
  ).run(id, project, from, recipient.id, body, reply, now);
  return { id, from, to: recipient.id, text: body, replyTo: reply, createdAt: now };
}
