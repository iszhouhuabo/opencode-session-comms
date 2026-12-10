#!/usr/bin/env node
// project-comms CLI: a local inbox shared by agents in one Git project.

import {
  PAGE_SIZE,
  CommsError,
  authenticate,
  createSession,
  getPeer,
  getReceivedMessage,
  listPeers,
  messagesAfter,
  openStateDatabase,
  peerView,
  publicMessage,
  resolveProject,
  setActivity,
  storeMessage,
  usageError,
} from './store.mjs';

const POLL_MS = 100;

const USAGE = `project-comms - local multi-agent inbox for one Git project

Usage:
  project-comms join --name NAME
  project-comms peers
  project-comms activity --text TEXT
  project-comms send --to PEER --text TEXT [--reply-to MESSAGE]
  project-comms inbox [--after MESSAGE] [--follow]
  project-comms --help

join prints a new session token. Export it for the other commands:
  export PROJECT_COMMS_SESSION="$(project-comms join --name my-agent)"

All commands operate on the Git project of the current directory; linked
worktrees share one project. State is private to this OS account under
$XDG_STATE_HOME/project-comms (default ~/.local/state/project-comms).
activity --text '' clears your activity. inbox prints one JSON object per line.
`;

const COMMANDS = {
  join: { values: ['--name'], flags: [], required: ['--name'] },
  peers: { values: [], flags: [], required: [] },
  activity: { values: ['--text'], flags: [], required: ['--text'] },
  send: {
    values: ['--to', '--text', '--reply-to'],
    flags: [],
    required: ['--to', '--text'],
  },
  inbox: { values: ['--after'], flags: ['--follow'], required: [] },
};

function parseOptions(command, args) {
  const spec = COMMANDS[command];
  if (!spec) throw usageError(`unknown command: ${command}`);
  const options = {};
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (!arg.startsWith('--')) {
      throw usageError(`unexpected argument: ${arg}`);
    }
    const equals = arg.indexOf('=');
    const name = equals === -1 ? arg : arg.slice(0, equals);
    const inline = equals === -1 ? undefined : arg.slice(equals + 1);
    if (spec.flags.includes(name)) {
      if (inline !== undefined) throw usageError(`${name} does not take a value`);
      options[name] = true;
      continue;
    }
    if (!spec.values.includes(name)) {
      throw usageError(`unknown option: ${name}`);
    }
    if (inline !== undefined) {
      options[name] = inline;
      continue;
    }
    i += 1;
    if (i >= args.length) throw usageError(`${name} requires a value`);
    options[name] = args[i];
  }
  for (const name of spec.required) {
    if (!(name in options)) throw usageError(`${name} is required`);
  }
  return options;
}

function requireSession(db, project) {
  const token = process.env.PROJECT_COMMS_SESSION;
  if (typeof token !== 'string' || token.length === 0) {
    throw new CommsError(
      'PROJECT_COMMS_SESSION is not set; run join and export its token',
    );
  }
  return authenticate(db, token, project);
}

function writeLine(line) {
  return new Promise((resolve) => {
    if (process.stdout.write(`${line}\n`)) {
      resolve();
    } else {
      process.stdout.once('drain', resolve);
    }
  });
}

function writeJson(value) {
  return writeLine(JSON.stringify(value));
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function printMessages(db, project, recipient, fromSeq) {
  let cursor = fromSeq;
  for (;;) {
    const rows = messagesAfter(db, project, recipient, cursor, PAGE_SIZE);
    for (const row of rows) {
      await writeJson(publicMessage(row));
      cursor = row.seq;
    }
    if (rows.length < PAGE_SIZE) return cursor;
  }
}

async function run(command, db, project, worktree, options) {
  switch (command) {
    case 'join': {
      const { token } = createSession(db, {
        project,
        worktree,
        name: options['--name'],
      });
      await writeLine(token);
      return 0;
    }
    case 'peers': {
      const self = requireSession(db, project);
      await writeJson(listPeers(db, project).map((row) => peerView(row, self.id)));
      return 0;
    }
    case 'activity': {
      const self = requireSession(db, project);
      setActivity(db, self.id, options['--text']);
      await writeJson(peerView(getPeer(db, project, self.id), self.id));
      return 0;
    }
    case 'send': {
      const self = requireSession(db, project);
      await writeJson(
        storeMessage(db, {
          project,
          from: self.id,
          to: options['--to'],
          text: options['--text'],
          replyTo: options['--reply-to'] ?? null,
        }),
      );
      return 0;
    }
    case 'inbox': {
      const self = requireSession(db, project);
      let cursor = 0;
      if (options['--after'] !== undefined) {
        const row = getReceivedMessage(db, project, self.id, options['--after']);
        if (!row) {
          throw new CommsError(
            'cursor is not a message received by this session in this project',
          );
        }
        cursor = row.seq;
      }
      if (options['--follow']) {
        for (;;) {
          cursor = await printMessages(db, project, self.id, cursor);
          await sleep(POLL_MS);
        }
      }
      await printMessages(db, project, self.id, cursor);
      return 0;
    }
    default:
      throw usageError(`unknown command: ${command}`);
  }
}

function fail(err) {
  const message =
    err instanceof CommsError ? err.message : (err?.message ?? 'unexpected error');
  process.stderr.write(`project-comms: ${message}\n`);
  if (err instanceof CommsError && err.kind === 'usage') {
    process.stderr.write('Run project-comms --help for usage.\n');
    return 2;
  }
  return 1;
}

async function main(argv) {
  if (argv.length === 0) {
    process.stderr.write(USAGE);
    return 2;
  }
  if (argv[0] === '-h' || argv[0] === 'help' || argv[0] === '--help') {
    process.stdout.write(USAGE);
    return 0;
  }
  const [command, ...rest] = argv;
  try {
    const options = parseOptions(command, rest);
    const { project, worktree } = resolveProject();
    const db = openStateDatabase();
    try {
      return await run(command, db, project, worktree, options);
    } finally {
      db.close();
    }
  } catch (err) {
    return fail(err);
  }
}

process.stdout.on('error', (err) => {
  if (err?.code === 'EPIPE') process.exit(0);
  throw err;
});

main(process.argv.slice(2)).then(
  (code) => {
    process.exitCode = code;
  },
  (err) => {
    process.exitCode = fail(err);
  },
);
