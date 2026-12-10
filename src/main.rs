// project-comms CLI: a local inbox shared by agents in one Git project.

mod follow;
mod ipc;
mod project;
mod store;

use std::collections::{HashMap, HashSet};
use std::io::{self, Read, Write};
use std::process::ExitCode;

use rusqlite::Connection;
use serde::Serialize;

use crate::follow::Follow;
use crate::project::Project;
use crate::store::{
    Enrollment, Error, Harness, Kind, NativeIdentity, NativeObservation, Result, Session, Target,
};

const MAX_NATIVE_METADATA_BYTES: u64 = 32 * 1024;

const USAGE: &str = "project-comms - local messages for one Git project

Everyday commands:
  project-comms send TARGET TEXT     Store a message for a peer ID
  project-comms inbox                Read messages as JSON Lines
  project-comms reply MESSAGE TEXT  Reply to a received message ID
  project-comms peers                List enrolled peers and IDs

Local IPC (one server per project; same-account trust):
  project-comms serve                    Run the local IPC server
  project-comms ipc join NAME            Enroll a session; prints a capability
  project-comms ipc peers                List enrolled peers
  project-comms ipc activity --text TEXT Set or clear advisory activity
  project-comms ipc send TARGET          Send stdin text to a peer or title
  project-comms ipc inbox [AFTER]        Read messages as JSON Lines
  project-comms ipc reply MESSAGE        Reply with stdin text
  project-comms ipc withdraw             Stop incoming mail
  project-comms ipc batch                Run NDJSON IPC requests on one connection

The ipc client reads its capability from PROJECT_COMMS_TOKEN_FILE, a private
0600 file, never from arguments or the environment. join prints a capability
for redirection under umask 077. The direct commands above are retained for
same-UID compatibility and rollback; they do not provide security isolation.

One-time setup:
  project-comms join --name NAME     Enroll an agent session
  project-comms join --operator      Enroll yourself as operator
  project-comms prune [--days N]     Withdraw peers idle longer than N days (default 7)

Export the token printed by join as PROJECT_COMMS_SESSION. Reuse it for the
same session. Run commands from the target Git project. Sending does not
open or wake a session.

See README.md for title routing, advanced commands, and migration.
";

struct Command {
    name: &'static str,
    values: &'static [&'static str],
    flags: &'static [&'static str],
    required: &'static [&'static str],
}

const COMMANDS: &[Command] = &[
    Command {
        name: "join",
        values: &["--name"],
        flags: &["--operator"],
        required: &[],
    },
    Command {
        name: "peers",
        values: &[],
        flags: &[],
        required: &[],
    },
    Command {
        name: "activity",
        values: &["--text"],
        flags: &[],
        required: &["--text"],
    },
    Command {
        name: "send",
        values: &["--to", "--text", "--reply-to"],
        flags: &[],
        required: &["--to", "--text"],
    },
    Command {
        name: "reply",
        values: &[],
        flags: &[],
        required: &[],
    },
    Command {
        name: "inbox",
        values: &["--after"],
        flags: &["--follow"],
        required: &[],
    },
    Command {
        name: "withdraw",
        values: &[],
        flags: &[],
        required: &[],
    },
    Command {
        name: "prune",
        values: &["--days"],
        flags: &[],
        required: &[],
    },
    Command {
        name: "migrate",
        values: &[],
        flags: &[],
        required: &[],
    },
    Command {
        name: "native",
        values: &[],
        flags: &[],
        required: &[],
    },
];

struct PositionalSend {
    selector: String,
    harness: Option<Harness>,
}

#[derive(Default)]
struct Options {
    values: HashMap<&'static str, String>,
    flags: HashSet<&'static str>,
    send: Option<PositionalSend>,
}

impl Options {
    fn value(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(String::as_str)
    }

    fn flag(&self, name: &str) -> bool {
        self.flags.contains(name)
    }
}

#[derive(Serialize)]
struct Withdrawn {
    withdrawn: bool,
}

#[derive(Serialize)]
struct Revision {
    revision: i64,
}

fn main() -> ExitCode {
    match run() {
        Ok(code) => code,
        Err(error) => report(error),
    }
}

fn run() -> Result<ExitCode> {
    let arguments = std::env::args_os()
        .skip(1)
        .map(|argument| {
            argument
                .into_string()
                .map_err(|_| Error::usage("arguments must be valid UTF-8"))
        })
        .collect::<Result<Vec<_>>>()?;
    if arguments.is_empty() {
        let mut stderr = io::stderr().lock();
        let _ = stderr.write_all(USAGE.as_bytes());
        return Ok(ExitCode::from(2));
    }
    if matches!(arguments[0].as_str(), "-h" | "help" | "--help") {
        let mut stdout = io::stdout().lock();
        let _ = stdout.write_all(USAGE.as_bytes());
        let _ = stdout.flush();
        return Ok(ExitCode::SUCCESS);
    }

    let command = arguments[0].as_str();
    if command == "serve" {
        if arguments.len() != 1 {
            return Err(Error::usage("serve takes no arguments"));
        }
        ipc::serve()?;
        return Ok(ExitCode::SUCCESS);
    }
    if command == "ipc" {
        ipc::client(&arguments[1..])?;
        return Ok(ExitCode::SUCCESS);
    }
    let spec = COMMANDS
        .iter()
        .find(|spec| spec.name == command)
        .ok_or_else(|| Error::usage("unknown command"))?;
    // Parsing and arity checks finish before Git discovery or state access.
    let options = parse_options(spec, &arguments[1..])?;
    let project = project::resolve()?;
    if command == "migrate" {
        let counts = store::migrate(&project.project)?;
        write_json(&counts)?;
        return Ok(ExitCode::SUCCESS);
    }
    let path = store::prepare_database()?;
    // Subscribe before opening SQLite and verify the paths before reading.
    let follow = (command == "inbox" && options.flag("--follow"))
        .then(|| Follow::new(&path))
        .transpose()?;
    let database = store::open(&path)?;
    if command == "inbox" {
        inbox(&database, &project, &options, follow)?;
    } else {
        execute(command, &database, &project, &options)?;
    }
    Ok(ExitCode::SUCCESS)
}

fn parse_options(spec: &Command, arguments: &[String]) -> Result<Options> {
    match spec.name {
        "join" => {
            let options = parse_flags(spec, arguments)?;
            let operator = options.flag("--operator");
            let named = options.values.contains_key("--name");
            if operator == named {
                return Err(Error::usage(if operator {
                    "join --operator cannot be combined with --name"
                } else {
                    "join requires --name NAME or --operator"
                }));
            }
            Ok(options)
        }
        "send" => parse_send(spec, arguments),
        "native" => parse_native(arguments),
        // reply takes exactly MESSAGE and TEXT. MESSAGE must not look like an
        // option, so flag forms such as "--to" are refused; TEXT is literal and
        // may start with a dash. Both checks run before any project or state
        // access.
        "reply" => parse_reply(arguments),
        _ => parse_flags(spec, arguments),
    }
}

fn parse_reply(arguments: &[String]) -> Result<Options> {
    let [message, text] = arguments else {
        return Err(Error::usage(
            "reply takes exactly MESSAGE and TEXT arguments",
        ));
    };
    if message.starts_with('-') {
        return Err(Error::usage("reply MESSAGE must not start with '-'"));
    }
    let mut options = Options::default();
    options.values.insert("message", message.clone());
    options.values.insert("--text", text.clone());
    Ok(options)
}

fn parse_send(spec: &Command, arguments: &[String]) -> Result<Options> {
    // The first token picks the form. Legacy sends always start with a flag;
    // positional sends start with TARGET, "--", or --harness. This keeps a
    // later literal body such as "--text" from being read as a legacy flag.
    let legacy = arguments.first().is_some_and(|first| {
        first.starts_with('-')
            && first.as_str() != "--"
            && matches!(option_name(first), "--to" | "--text" | "--reply-to")
    });
    if legacy {
        return parse_flags(spec, arguments);
    }
    parse_positional_send(arguments)
}

fn parse_positional_send(arguments: &[String]) -> Result<Options> {
    let mut index = 0;
    let mut escaped = false;
    let mut harness = None;
    match arguments.first().map(String::as_str) {
        Some("--") => {
            escaped = true;
            index = 1;
        }
        Some("--harness") => {
            let Some(value) = arguments.get(1) else {
                return Err(Error::usage("option requires a value"));
            };
            harness = Some(Harness::parse(value)?);
            index = 2;
        }
        Some(first) => {
            if let Some(value) = first.strip_prefix("--harness=") {
                harness = Some(Harness::parse(value)?);
                index = 1;
            }
        }
        None => {}
    }
    if harness.is_some()
        && arguments
            .get(index)
            .is_some_and(|argument| argument == "--")
    {
        escaped = true;
        index += 1;
    }
    let [target, text] = &arguments[index..] else {
        return Err(Error::usage("send takes exactly TARGET and TEXT"));
    };
    if !escaped && target.starts_with('-') {
        return Err(Error::usage("put -- before a TARGET that starts with '-'"));
    }
    let mut options = Options::default();
    // TEXT is literal: a dash prefix is body text, not an option.
    options.values.insert("--text", text.clone());
    options.send = Some(PositionalSend {
        selector: target.clone(),
        harness,
    });
    Ok(options)
}

fn parse_native(arguments: &[String]) -> Result<Options> {
    let [subcommand] = arguments else {
        return Err(Error::usage(
            "native takes exactly one subcommand: bind or observe",
        ));
    };
    if !matches!(subcommand.as_str(), "bind" | "observe") {
        return Err(Error::usage(
            "native takes exactly one subcommand: bind or observe",
        ));
    }
    let mut options = Options::default();
    options.values.insert("subcommand", subcommand.clone());
    Ok(options)
}

fn parse_flags(spec: &Command, arguments: &[String]) -> Result<Options> {
    let mut options = Options::default();
    let mut index = 0;
    while index < arguments.len() {
        let argument = &arguments[index];
        index += 1;
        if !argument.starts_with("--") {
            return Err(Error::usage("unexpected argument"));
        }
        let (name, inline) = match argument.split_once('=') {
            Some((name, inline)) => (name, Some(inline)),
            None => (argument.as_str(), None),
        };
        if let Some(flag) = spec.flags.iter().find(|flag| **flag == name) {
            if inline.is_some() {
                return Err(Error::usage("option does not take a value"));
            }
            options.flags.insert(*flag);
            continue;
        }
        let Some(value) = spec.values.iter().find(|value| **value == name) else {
            return Err(Error::usage("unknown option"));
        };
        let text = match inline {
            Some(inline) => inline.to_owned(),
            None => {
                let Some(next) = arguments.get(index) else {
                    return Err(Error::usage("option requires a value"));
                };
                index += 1;
                next.clone()
            }
        };
        options.values.insert(*value, text);
    }
    for required in spec.required {
        if !options.values.contains_key(required) {
            return Err(Error::usage("required option is missing"));
        }
    }
    Ok(options)
}

fn option_name(argument: &str) -> &str {
    argument.split_once('=').map_or(argument, |(name, _)| name)
}

fn execute(
    command: &str,
    database: &Connection,
    project: &Project,
    options: &Options,
) -> Result<()> {
    match command {
        "join" => {
            let enrollment = if options.flag("--operator") {
                Enrollment::Operator
            } else {
                Enrollment::Named(required(options, "--name")?)
            };
            let token =
                store::create_session(database, &project.project, &project.worktree, enrollment)?;
            write_line(&token)
        }
        "peers" => {
            let mut session = require_session(database, &project.project)?;
            let _ = store::touch_if_stale_read(database, &mut session)?;
            let peers = store::list_peers(database, &project.project)?;
            let views = peers
                .iter()
                .map(|peer| store::peer_view(peer, &session.id))
                .collect::<Vec<_>>();
            write_json(&views)
        }
        "activity" => {
            let session = require_session(database, &project.project)?;
            let text = required(options, "--text")?;
            store::set_activity(database, &session.id, text)?;
            let peer = store::get_peer(database, &project.project, &session.id)?;
            write_json(&store::peer_view(&peer, &session.id))
        }
        "send" => {
            let mut session = require_session(database, &project.project)?;
            let text = required(options, "--text")?;
            let (target, reply_to) = match &options.send {
                Some(PositionalSend { selector, harness }) => (
                    Target::Positional {
                        selector: selector.as_str(),
                        harness: *harness,
                    },
                    None,
                ),
                None => (
                    Target::Id(required(options, "--to")?),
                    options.value("--reply-to"),
                ),
            };
            let message = store::store_message(
                database,
                &project.project,
                &mut session,
                target,
                text,
                reply_to,
            )?;
            write_json(&message)
        }
        "reply" => {
            let mut session = require_session(database, &project.project)?;
            let message = store::reply_to_message(
                database,
                &project.project,
                &mut session,
                required(options, "message")?,
                required(options, "--text")?,
            )?;
            write_json(&message)
        }
        "withdraw" => {
            let session = require_session(database, &project.project)?;
            store::withdraw(database, &project.project, &session.id)?;
            write_json(&Withdrawn { withdrawn: true })
        }
        "prune" => {
            let days = match options.value("--days") {
                Some(raw) => raw
                    .parse::<u64>()
                    .map_err(|_| Error::usage("prune --days must be a positive integer"))?,
                None => store::DEFAULT_STALE_PEER_DAYS,
            };
            let pruned = store::prune_stale_peers(database, &project.project, days)?;
            write_json(&pruned)
        }
        "native" => native(database, project, options),
        _ => Err(Error::usage("unknown command")),
    }
}

fn native(database: &Connection, project: &Project, options: &Options) -> Result<()> {
    let session = require_session(database, &project.project)?;
    match options.value("subcommand") {
        Some("bind") => {
            let metadata = read_native_metadata()?;
            let identity: NativeIdentity = serde_json::from_slice(&metadata)
                .map_err(|_| Error::new("invalid native bind metadata"))?;
            let revision = store::bind_native(
                database,
                &project.project,
                &project.worktree,
                &session.id,
                &identity,
            )?;
            write_json(&Revision { revision })
        }
        Some("observe") => {
            let metadata = read_native_metadata()?;
            let observation: NativeObservation = serde_json::from_slice(&metadata)
                .map_err(|_| Error::new("invalid native observe metadata"))?;
            let revision = store::observe_native(
                database,
                &project.project,
                &project.worktree,
                &session.id,
                &observation,
            )?;
            write_json(&Revision { revision })
        }
        _ => Err(Error::usage(
            "native takes exactly one subcommand: bind or observe",
        )),
    }
}

fn read_native_metadata() -> Result<Vec<u8>> {
    let mut metadata = Vec::new();
    io::stdin()
        .lock()
        .take(MAX_NATIVE_METADATA_BYTES + 1)
        .read_to_end(&mut metadata)
        .map_err(|_| Error::new("cannot read native metadata from stdin"))?;
    if metadata.len() as u64 > MAX_NATIVE_METADATA_BYTES {
        return Err(Error::new("native metadata exceeds 32 KiB"));
    }
    Ok(metadata)
}

fn inbox(
    database: &Connection,
    project: &Project,
    options: &Options,
    mut follow: Option<Follow>,
) -> Result<()> {
    if let Some(follower) = &follow {
        follower.check()?;
    }
    let mut session = require_session(database, &project.project)?;
    let _ = store::touch_if_stale_read(database, &mut session)?;
    let mut cursor = match options.value("--after") {
        Some(message) => {
            store::get_received_message(database, &project.project, &session.id, message)?
                .ok_or_else(|| {
                    Error::new("cursor is not a message received by this session in this project")
                })?
                .seq
        }
        None => 0,
    };
    loop {
        cursor = emit_messages(database, &project.project, &session.id, cursor)?;
        match &mut follow {
            Some(follower) => follower.wait()?,
            None => return Ok(()),
        }
    }
}

fn emit_messages(
    database: &Connection,
    project: &str,
    recipient: &str,
    mut cursor: i64,
) -> Result<i64> {
    loop {
        let messages =
            store::messages_after(database, project, recipient, cursor, store::PAGE_SIZE)?;
        let page_is_full = messages.len() == store::PAGE_SIZE;
        for message in &messages {
            write_json(&message.public())?;
            cursor = message.seq;
        }
        if !page_is_full {
            return Ok(cursor);
        }
    }
}

fn require_session(database: &Connection, project: &str) -> Result<Session> {
    let token = std::env::var_os("PROJECT_COMMS_SESSION").filter(|token| !token.is_empty());
    let Some(token) = token else {
        return Err(Error::new(
            "PROJECT_COMMS_SESSION is not set; run join and export its token",
        ));
    };
    let token = token
        .to_str()
        .ok_or_else(|| Error::new("invalid session token"))?;
    store::authenticate(database, token, project)
}

fn required<'a>(options: &'a Options, name: &str) -> Result<&'a str> {
    options
        .value(name)
        .ok_or_else(|| Error::usage("required option is missing"))
}

fn write_json(value: &impl Serialize) -> Result<()> {
    let line = serde_json::to_string(value).map_err(|_| Error::new("cannot encode JSON output"))?;
    write_line(&line)
}

fn write_line(line: &str) -> Result<()> {
    let mut stdout = io::stdout().lock();
    if let Err(error) = writeln!(stdout, "{line}") {
        return write_error(error);
    }
    if let Err(error) = stdout.flush() {
        return write_error(error);
    }
    Ok(())
}

fn write_error(error: io::Error) -> Result<()> {
    if error.kind() == io::ErrorKind::BrokenPipe {
        Err(Error::closed())
    } else {
        Err(Error::new("cannot write output"))
    }
}

fn report(error: Error) -> ExitCode {
    if error.kind == Kind::Closed {
        return ExitCode::SUCCESS;
    }
    let mut stderr = io::stderr().lock();
    let _ = writeln!(stderr, "project-comms: {}", error.message);
    if error.kind == Kind::Usage {
        let _ = writeln!(stderr, "Run project-comms --help for usage.");
        ExitCode::from(2)
    } else {
        ExitCode::from(1)
    }
}
