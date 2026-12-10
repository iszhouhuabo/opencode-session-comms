// Private local state for project-comms: a versioned SQLite store shared by
// the peers of one Git project under one OS account.

use std::fs;
use std::io;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rusqlite::{
    Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior, config::DbConfig,
    params, types::Type,
};
use rustix::fs::{Mode, OFlags};
use rustix::process::{geteuid, umask};
use serde::{Deserialize, Deserializer, Serialize};
use sha2::{Digest, Sha256};

pub(crate) const PAGE_SIZE: usize = 200;

const DB_NAME: &str = "comms-v2.db";
const V1_DB_NAME: &str = "comms-v1.db";
const APPLICATION_ID: i32 = 0x5043_4D53; // "PCMS"
const SCHEMA_VERSION: i64 = 2;
const V1_SCHEMA_VERSION: i64 = 1;
const SETUP_TIMEOUT: Duration = Duration::from_secs(10);
const RETRY_DELAY: Duration = Duration::from_millis(25);
const MAX_NAME_LENGTH: usize = 64;
const MAX_ACTIVITY_BYTES: usize = 1024;
pub(crate) const MAX_TEXT_BYTES: usize = 16 * 1024;
const MAX_ID_LENGTH: usize = 256;
const MAX_TOKEN_LENGTH: usize = 256;
const MAX_TITLE_BYTES: usize = 4 * 1024;
const MAX_AMBIGUOUS_CHOICES: usize = 5;
const MAX_DIAGNOSTIC_CHARS: usize = 200;
const LAST_SEEN_REFRESH_MS: i64 = 60_000;
const STALE_READ_REFRESH_MS: i64 = 6 * 3_600 * 1000;
const MS_PER_DAY: i64 = 86_400_000;
pub(crate) const DEFAULT_STALE_PEER_DAYS: u64 = 7;
const MAX_STALE_PEER_DAYS: u64 = 3650;
const BASE64URL: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

const PEERS_TABLE: &str = "CREATE TABLE peers (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL,
  name TEXT NOT NULL,
  worktree TEXT NOT NULL,
  token_hash TEXT NOT NULL UNIQUE,
  activity TEXT,
  enrollment TEXT NOT NULL,
  withdrawn INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  last_seen_at INTEGER NOT NULL
)";

const MESSAGES_TABLE: &str = "CREATE TABLE messages (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE,
  project TEXT NOT NULL,
  sender TEXT NOT NULL,
  recipient TEXT NOT NULL,
  text TEXT NOT NULL,
  reply_to TEXT,
  created_at INTEGER NOT NULL
)";

const NATIVE_BINDINGS_TABLE: &str = "CREATE TABLE native_bindings (
  harness TEXT NOT NULL,
  store TEXT NOT NULL,
  session TEXT NOT NULL,
  project TEXT NOT NULL,
  worktree TEXT NOT NULL,
  peer_id TEXT NOT NULL UNIQUE,
  title TEXT,
  revision INTEGER NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (harness, store, session)
)";

const PEERS_INDEX: &str = "CREATE INDEX peers_by_project ON peers(project, created_at)";
const MESSAGES_INDEX: &str =
    "CREATE INDEX messages_by_recipient ON messages(project, recipient, seq)";
const NATIVE_BINDINGS_INDEX: &str =
    "CREATE INDEX native_bindings_by_title ON native_bindings(project, title, harness)";

// Owned schema in creation order. The stored SQL text is compared verbatim as
// an unordered set, so these statements are the canonical file format.
const SCHEMA: &[(&str, &str, &str)] = &[
    ("table", "peers", PEERS_TABLE),
    ("index", "peers_by_project", PEERS_INDEX),
    ("table", "messages", MESSAGES_TABLE),
    ("index", "messages_by_recipient", MESSAGES_INDEX),
    ("table", "native_bindings", NATIVE_BINDINGS_TABLE),
    ("index", "native_bindings_by_title", NATIVE_BINDINGS_INDEX),
];

// The imported database is the shipped v1 file: the same application marker and
// verbatim v1 statements. It is opened read-only and never migrated in place.
const V1_PEERS_TABLE: &str = "CREATE TABLE peers (
  id TEXT PRIMARY KEY,
  project TEXT NOT NULL,
  name TEXT NOT NULL,
  worktree TEXT NOT NULL,
  token_hash TEXT NOT NULL UNIQUE,
  activity TEXT,
  created_at INTEGER NOT NULL,
  last_seen_at INTEGER NOT NULL
)";

const V1_SCHEMA: &[(&str, &str, &str)] = &[
    ("table", "peers", V1_PEERS_TABLE),
    ("index", "peers_by_project", PEERS_INDEX),
    ("table", "messages", MESSAGES_TABLE),
    ("index", "messages_by_recipient", MESSAGES_INDEX),
];

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Failure,
    Usage,
    Closed,
}

pub(crate) struct Error {
    pub(crate) message: String,
    pub(crate) kind: Kind,
}

impl Error {
    pub(crate) fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: Kind::Failure,
        }
    }

    pub(crate) fn usage(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            kind: Kind::Usage,
        }
    }

    pub(crate) fn closed() -> Self {
        Self {
            message: String::new(),
            kind: Kind::Closed,
        }
    }
}

pub(crate) type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Harness {
    OpenCode,
    Agy,
}

impl Harness {
    pub(crate) fn parse(value: &str) -> Result<Self> {
        Self::from_stored(value)
            .ok_or_else(|| Error::usage(format!("unknown harness {value:?}; use opencode or agy")))
    }

    fn from_stored(value: &str) -> Option<Self> {
        match value {
            "opencode" => Some(Self::OpenCode),
            "agy" => Some(Self::Agy),
            _ => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::OpenCode => "opencode",
            Self::Agy => "agy",
        }
    }
}

pub(crate) enum Enrollment<'a> {
    Named(&'a str),
    Operator,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum EnrollmentKind {
    Named,
    Operator,
}

impl EnrollmentKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Named => "named",
            Self::Operator => "operator",
        }
    }

    fn from_stored(value: &str) -> Result<Self> {
        match value {
            "named" => Ok(Self::Named),
            "operator" => Ok(Self::Operator),
            _ => Err(Error::new("state database has an invalid enrollment kind")),
        }
    }

    pub(crate) fn sender_display_name(self) -> Option<String> {
        match self {
            Self::Operator => Some("operatore".to_owned()),
            Self::Named => None,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeIdentity {
    pub(crate) harness: Harness,
    pub(crate) store: String,
    pub(crate) session: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NativeObservation {
    pub(crate) identity: NativeIdentity,
    #[serde(rename = "ifRevision")]
    pub(crate) if_revision: i64,
    // An explicit null clears the title; a missing field is invalid. The custom
    // deserializer also stops serde from treating the absent field as null.
    #[serde(deserialize_with = "deserialize_nullable_string")]
    pub(crate) title: Option<String>,
}

fn deserialize_nullable_string<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer)
}

pub(crate) enum Target<'a> {
    Id(&'a str),
    Positional {
        selector: &'a str,
        harness: Option<Harness>,
    },
}

#[derive(Serialize)]
pub(crate) struct ImportCounts {
    pub(crate) peers: usize,
    pub(crate) messages: usize,
}

#[derive(Serialize)]
pub(crate) struct Pruned {
    pub(crate) pruned: usize,
    #[serde(rename = "olderThanDays")]
    pub(crate) older_than_days: u64,
}

#[derive(Clone)]
pub(crate) struct Session {
    pub(crate) id: String,
    pub(crate) enrollment: EnrollmentKind,
    pub(crate) withdrawn: bool,
    pub(crate) last_seen_at: i64,
}

#[derive(Clone)]
pub(crate) struct Peer {
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) worktree: String,
    pub(crate) activity: Option<String>,
    pub(crate) last_seen_at: i64,
    harness: Option<Harness>,
    title: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct PeerView {
    id: String,
    name: String,
    worktree: String,
    activity: Option<String>,
    #[serde(rename = "lastSeenAt")]
    last_seen_at: i64,
    #[serde(rename = "self")]
    is_self: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    harness: Option<Harness>,
    #[serde(skip_serializing_if = "Option::is_none")]
    title: Option<String>,
}

pub(crate) struct Message {
    pub(crate) seq: i64,
    id: String,
    sender: String,
    recipient: String,
    text: String,
    reply_to: Option<String>,
    created_at: i64,
    from_display: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct PublicMessage {
    id: String,
    from: String,
    to: String,
    text: String,
    #[serde(rename = "replyTo")]
    reply_to: Option<String>,
    #[serde(rename = "createdAt")]
    created_at: i64,
    #[serde(rename = "fromDisplay", skip_serializing_if = "Option::is_none")]
    from_display: Option<String>,
}

impl Message {
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn public(&self) -> PublicMessage {
        PublicMessage {
            id: self.id.clone(),
            from: self.sender.clone(),
            to: self.recipient.clone(),
            text: self.text.clone(),
            reply_to: self.reply_to.clone(),
            created_at: self.created_at,
            from_display: self.from_display.clone(),
        }
    }
}

impl PeerView {
    fn new(peer: &Peer, self_id: &str) -> Self {
        Self {
            id: peer.id.clone(),
            name: peer.name.clone(),
            worktree: peer.worktree.clone(),
            activity: peer.activity.clone(),
            last_seen_at: peer.last_seen_at,
            is_self: peer.id == self_id,
            harness: peer.harness,
            title: peer.title.clone(),
        }
    }
}

pub(crate) fn database_path() -> Result<PathBuf> {
    Ok(state_directory()?.join(DB_NAME))
}

pub(crate) fn prepare_database() -> Result<PathBuf> {
    let uid = geteuid().as_raw();
    umask(Mode::from_bits_truncate(0o077));

    let directory = prepare_state_directory(uid)?;

    let file = directory.join(DB_NAME);
    inspect_existing(&file, uid, "state database")?;
    inspect_database_sidecars(&file, uid)?;
    open_database_file(&file, uid)?;
    Ok(file)
}

pub(crate) fn open(file: &Path) -> Result<Connection> {
    let preflight_state = preflight(file)?;
    let already_wal = matches!(preflight_state, StoreState::Owned) && is_wal_header(file);

    let mut database = Connection::open_with_flags(
        file,
        OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|error| Error::new(format!("cannot open state database: {error}")))?;
    setup(&mut database, preflight_state, already_wal)?;
    // SQLite creates sidecars with the process umask; verify rather than chmod.
    inspect_database_sidecars(file, geteuid().as_raw())?;
    Ok(database)
}

pub(crate) fn data_version(database: &Connection) -> Result<i64> {
    let mut statement = database
        .prepare_cached("PRAGMA data_version")
        .map_err(|error| database_error("cannot read database version", error))?;
    statement
        .query_row(params![], |row| row.get(0))
        .map_err(|error| database_error("cannot read database version", error))
}

pub(crate) fn checkpoint(database: &Connection) {
    let _ = database.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
}

fn is_wal_header(file: &Path) -> bool {
    use std::io::Read as _;
    let Ok(mut opened) = fs::OpenOptions::new()
        .read(true)
        .custom_flags((OFlags::NOFOLLOW | OFlags::CLOEXEC).bits() as i32)
        .open(file)
    else {
        return false;
    };
    let mut header = [0u8; 20];
    if opened.read_exact(&mut header).is_err() {
        return false;
    }
    &header[..16] == b"SQLite format 3\0" && header[18] == 2 && header[19] == 2
}

fn inspect_database_sidecars(file: &Path, uid: u32) -> Result<()> {
    inspect_existing(&sidecar(file, "-wal"), uid, "state database WAL")?;
    inspect_existing(&sidecar(file, "-shm"), uid, "state database SHM")?;
    inspect_existing(&sidecar(file, "-journal"), uid, "state database journal")
}

fn prepare_state_directory(uid: u32) -> Result<PathBuf> {
    let directory = state_directory()?;
    fs::create_dir_all(&directory)
        .map_err(|error| Error::new(format!("cannot create state directory: {error}")))?;
    let metadata = fs::symlink_metadata(&directory)
        .map_err(|error| Error::new(format!("cannot inspect state directory: {error}")))?;
    assert_private_directory(&metadata, uid, "state directory")?;
    Ok(directory)
}

pub(crate) fn migrate(project: &str) -> Result<ImportCounts> {
    let uid = geteuid().as_raw();
    umask(Mode::from_bits_truncate(0o077));
    let directory = state_directory()?;
    let metadata = fs::symlink_metadata(&directory).map_err(|error| {
        if error.kind() == io::ErrorKind::NotFound {
            Error::new("no legacy state database to import")
        } else {
            Error::new(format!("cannot inspect state directory: {error}"))
        }
    })?;
    assert_private_directory(&metadata, uid, "state directory")?;

    // The source is a fixed, private sibling opened read-only with NOFOLLOW.
    // Its sidecars are checked before SQLite may touch them.
    let source_file = directory.join(V1_DB_NAME);
    match fs::symlink_metadata(&source_file) {
        Ok(metadata) => assert_private_file(&metadata, uid, "legacy state database")?,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Err(Error::new("no legacy state database to import"));
        }
        Err(error) => {
            return Err(Error::new(format!(
                "cannot inspect legacy state database: {error}"
            )));
        }
    }
    let source_wal = sidecar(&source_file, "-wal");
    let source_shm = sidecar(&source_file, "-shm");
    let source_journal = sidecar(&source_file, "-journal");
    inspect_existing(&source_wal, uid, "legacy state database WAL")?;
    inspect_existing(&source_shm, uid, "legacy state database SHM")?;
    inspect_existing(&source_journal, uid, "legacy state database journal")?;

    let source = Connection::open_with_flags(
        &source_file,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|error| Error::new(format!("cannot open legacy state database: {error}")))?;
    source
        .busy_timeout(SETUP_TIMEOUT)
        .map_err(|error| database_error("cannot configure legacy state database", error))?;
    // One read transaction is the import snapshot; identity, schema and rows are
    // read from the same snapshot.
    let source_transaction = Transaction::new_unchecked(&source, TransactionBehavior::Deferred)
        .map_err(|error| database_error("cannot read legacy state database", error))?;
    inspect_source(&source_transaction)?;
    if source_project_is_empty(&source_transaction, project)? {
        return Ok(ImportCounts {
            peers: 0,
            messages: 0,
        });
    }
    if !source_references_are_valid(&source_transaction, project)? {
        return Err(Error::new(
            "legacy state database has broken message references; refusing to import",
        ));
    }

    // Only now may the destination be created; an empty or absent source project
    // leaves the v2 store untouched.
    let database = open(&prepare_database()?)?;
    let destination = Transaction::new_unchecked(&database, TransactionBehavior::Immediate)
        .map_err(|error| database_error("cannot start import transaction", error))?;
    let occupied: i64 = destination
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM peers WHERE project = ?1)
                 OR EXISTS(SELECT 1 FROM messages WHERE project = ?1)",
            params![project],
            |row| row.get(0),
        )
        .map_err(|error| database_error("cannot inspect destination project", error))?;
    if occupied != 0 {
        return Err(Error::new(
            "destination project already has state; refusing to import",
        ));
    }
    let imported_peers = copy_source_peers(&source_transaction, &destination, project)?;
    let imported_messages = copy_source_messages(&source_transaction, &destination, project)?;
    destination
        .commit()
        .map_err(|error| database_error("cannot import legacy state database", error))?;
    drop(source_transaction);
    Ok(ImportCounts {
        peers: imported_peers,
        messages: imported_messages,
    })
}

fn inspect_source(database: &Connection) -> Result<()> {
    let application: i64 = database
        .query_row("PRAGMA application_id", params![], |row| row.get(0))
        .map_err(|error| database_error("cannot read legacy state database identity", error))?;
    let version: i64 = database
        .query_row("PRAGMA user_version", params![], |row| row.get(0))
        .map_err(|error| {
            database_error("cannot read legacy state database schema version", error)
        })?;
    if application != i64::from(APPLICATION_ID) || version != V1_SCHEMA_VERSION {
        return Err(Error::new(
            "legacy state database schema is not supported; refusing to import",
        ));
    }
    if !schema_matches(database, V1_SCHEMA)? {
        return Err(Error::new(
            "legacy state database schema is incompatible; refusing to import",
        ));
    }
    Ok(())
}

fn source_project_is_empty(database: &Connection, project: &str) -> Result<bool> {
    let occupied: i64 = database
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM peers WHERE project = ?1)
                 OR EXISTS(SELECT 1 FROM messages WHERE project = ?1)",
            params![project],
            |row| row.get(0),
        )
        .map_err(|error| database_error("cannot inspect legacy project", error))?;
    Ok(occupied == 0)
}

fn source_references_are_valid(database: &Connection, project: &str) -> Result<bool> {
    // A reply must point at an earlier message in the same project whose
    // direction is the reverse of this message; existence alone is not enough.
    let broken: i64 = database
        .query_row(
            "SELECT EXISTS(
               SELECT 1 FROM messages m
                WHERE m.project = ?1 AND (
                  NOT EXISTS (
                    SELECT 1 FROM peers p WHERE p.project = m.project AND p.id = m.sender
                  )
                  OR NOT EXISTS (
                    SELECT 1 FROM peers p WHERE p.project = m.project AND p.id = m.recipient
                  )
                  OR (
                    m.reply_to IS NOT NULL AND NOT EXISTS (
                      SELECT 1 FROM messages r
                       WHERE r.project = m.project AND r.id = m.reply_to
                         AND r.seq < m.seq
                         AND r.sender = m.recipient
                         AND r.recipient = m.sender
                    )
                  )
                )
             )",
            params![project],
            |row| row.get(0),
        )
        .map_err(|error| database_error("cannot validate legacy message references", error))?;
    Ok(broken == 0)
}

fn copy_source_peers(
    source: &Connection,
    destination: &Connection,
    project: &str,
) -> Result<usize> {
    let mut statement = source
        .prepare(
            "SELECT id, project, name, worktree, token_hash, activity, created_at, last_seen_at
               FROM peers WHERE project = ?1 ORDER BY created_at ASC, rowid ASC",
        )
        .map_err(|error| database_error("cannot read legacy peers", error))?;
    let rows = statement
        .query_map(params![project], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, i64>(7)?,
            ))
        })
        .map_err(|error| database_error("cannot read legacy peers", error))?;
    let mut imported = 0usize;
    for row in rows {
        let peer = row.map_err(|error| database_error("cannot read legacy peers", error))?;
        require_id(&peer.0)?;
        destination
            .execute(
                "INSERT INTO peers
                   (id, project, name, worktree, token_hash, activity, enrollment, withdrawn,
                    created_at, last_seen_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'named', 0, ?7, ?8)",
                params![
                    peer.0, peer.1, peer.2, peer.3, peer.4, peer.5, peer.6, peer.7
                ],
            )
            .map_err(|error| database_error("cannot import legacy peer", error))?;
        imported += 1;
    }
    Ok(imported)
}

fn copy_source_messages(
    source: &Connection,
    destination: &Connection,
    project: &str,
) -> Result<usize> {
    let mut statement = source
        .prepare(
            "SELECT id, project, sender, recipient, text, reply_to, created_at
               FROM messages WHERE project = ?1 ORDER BY seq ASC",
        )
        .map_err(|error| database_error("cannot read legacy messages", error))?;
    let rows = statement
        .query_map(params![project], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, i64>(6)?,
            ))
        })
        .map_err(|error| database_error("cannot read legacy messages", error))?;
    let mut imported = 0usize;
    for row in rows {
        let message = row.map_err(|error| database_error("cannot read legacy messages", error))?;
        require_id(&message.0)?;
        // The sequence is deliberately allocated fresh in source order.
        destination
            .execute(
                "INSERT INTO messages (id, project, sender, recipient, text, reply_to, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    message.0, message.1, message.2, message.3, message.4, message.5, message.6
                ],
            )
            .map_err(|error| database_error("cannot import legacy message", error))?;
        imported += 1;
    }
    Ok(imported)
}

pub(crate) fn create_session(
    database: &Connection,
    project: &str,
    worktree: &str,
    enrollment: Enrollment<'_>,
) -> Result<String> {
    let (name, enrollment) = match enrollment {
        Enrollment::Named(name) => (normalize_name(name)?, EnrollmentKind::Named),
        Enrollment::Operator => ("operatore", EnrollmentKind::Operator),
    };
    let now = now_ms()?;
    let _ = withdraw_stale_peers_before(
        database,
        project,
        now.saturating_sub(i64::try_from(DEFAULT_STALE_PEER_DAYS).unwrap_or(7) * MS_PER_DAY),
    )?;
    let id = new_id("p")?;
    let token = new_token()?;
    let mut statement = database
        .prepare_cached(
            "INSERT INTO peers
               (id, project, name, worktree, token_hash, activity, enrollment, withdrawn,
                created_at, last_seen_at)
             VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, 0, ?7, ?8)",
        )
        .map_err(|error| database_error("cannot create session", error))?;
    statement
        .execute(params![
            id,
            project,
            name,
            worktree,
            hash_token(&token),
            enrollment.as_str(),
            now,
            now
        ])
        .map_err(|error| database_error("cannot create session", error))?;
    Ok(token)
}

pub(crate) fn token_hash_key(token: &str) -> Result<[u8; 32]> {
    let value = require_token(token)?;
    Ok(Sha256::digest(value.as_bytes()).into())
}

pub(crate) fn authenticate(database: &Connection, token: &str, project: &str) -> Result<Session> {
    let digest = token_hash_key(token)?;
    authenticate_digest(database, &digest, project)
}

pub(crate) fn authenticate_digest(
    database: &Connection,
    digest: &[u8; 32],
    project: &str,
) -> Result<Session> {
    let hash_hex = hex(digest);
    let mut statement = database
        .prepare_cached(
            "SELECT id, project, enrollment, withdrawn, last_seen_at
               FROM peers WHERE token_hash = ?1",
        )
        .map_err(|error| database_error("cannot read session", error))?;
    let found = statement
        .query_row(params![hash_hex], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })
        .optional()
        .map_err(|error| database_error("cannot read session", error))?;
    let Some((id, session_project, enrollment, withdrawn, last_seen_at)) = found else {
        return Err(Error::new("invalid session token"));
    };
    if session_project != project {
        return Err(Error::new(
            "session belongs to a different Git project; run join here",
        ));
    }
    let enrollment = EnrollmentKind::from_stored(&enrollment)?;
    Ok(Session {
        id,
        enrollment,
        withdrawn: withdrawn != 0,
        last_seen_at,
    })
}

pub(crate) fn list_peers(database: &Connection, project: &str) -> Result<Vec<Peer>> {
    list_peers_query(database, project, -1)
}

// Paginated roster read for the IPC server: fetches `limit + 1` rows to detect
// truncation without an off-by-one false positive, resuming after an optional
// peer ID cursor in deterministic `(created_at, rowid)` order.
pub(crate) fn list_peers_page(
    database: &Connection,
    project: &str,
    after: Option<&str>,
    limit: usize,
) -> Result<(Vec<Peer>, bool)> {
    let fetch = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
    let mut peers = match after {
        None => list_peers_query(database, project, fetch)?,
        Some(cursor_id) => {
            let cursor_id = require_id(cursor_id)?;
            let mut cursor_stmt = database
                .prepare_cached(
                    "SELECT created_at, rowid FROM peers WHERE id = ?1 AND project = ?2",
                )
                .map_err(|error| database_error("cannot read peer cursor", error))?;
            let Some((created_at, rowid)) = cursor_stmt
                .query_row(params![cursor_id, project], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                })
                .optional()
                .map_err(|error| database_error("cannot read peer cursor", error))?
            else {
                return Err(Error::new("peer cursor not found in this project"));
            };
            let mut statement = database
                .prepare_cached(
                    "SELECT p.id, p.name, p.worktree, p.activity, p.last_seen_at, p.withdrawn,
                            b.harness, b.title
                       FROM peers p
                       LEFT JOIN native_bindings b
                         ON b.peer_id = p.id AND b.project = p.project AND b.worktree = p.worktree
                      WHERE p.project = ?1 AND p.withdrawn = 0
                        AND (p.created_at > ?2 OR (p.created_at = ?2 AND p.rowid > ?3))
                      ORDER BY p.created_at ASC, p.rowid ASC LIMIT ?4",
                )
                .map_err(|error| database_error("cannot read peers", error))?;
            let rows = statement
                .query_map(params![project, created_at, rowid, fetch], peer_row)
                .map_err(|error| database_error("cannot read peers", error))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|error| database_error("cannot read peers", error))?
        }
    };
    let more = peers.len() > limit;
    if more {
        peers.truncate(limit);
    }
    Ok((peers, more))
}

fn list_peers_query(database: &Connection, project: &str, limit: i64) -> Result<Vec<Peer>> {
    let mut statement = database
        .prepare_cached(
            "SELECT p.id, p.name, p.worktree, p.activity, p.last_seen_at, p.withdrawn,
                    b.harness, b.title
               FROM peers p
               LEFT JOIN native_bindings b
                 ON b.peer_id = p.id AND b.project = p.project AND b.worktree = p.worktree
              WHERE p.project = ?1 AND p.withdrawn = 0
              ORDER BY p.created_at ASC, p.rowid ASC LIMIT ?2",
        )
        .map_err(|error| database_error("cannot read peers", error))?;
    let rows = statement
        .query_map(params![project, limit], peer_row)
        .map_err(|error| database_error("cannot read peers", error))?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|error| database_error("cannot read peers", error))
}

pub(crate) fn peer_view(peer: &Peer, self_id: &str) -> PeerView {
    PeerView::new(peer, self_id)
}

pub(crate) fn get_peer(database: &Connection, project: &str, id: &str) -> Result<Peer> {
    let value = require_id(id)?;
    find_peer(database, project, value)?.ok_or_else(|| Error::new("peer not found in this project"))
}

fn find_peer(database: &Connection, project: &str, id: &str) -> Result<Option<Peer>> {
    let mut statement = database
        .prepare_cached(
            "SELECT p.id, p.name, p.worktree, p.activity, p.last_seen_at, p.withdrawn,
                    b.harness, b.title
               FROM peers p
               LEFT JOIN native_bindings b
                 ON b.peer_id = p.id AND b.project = p.project AND b.worktree = p.worktree
              WHERE p.id = ?1 AND p.project = ?2",
        )
        .map_err(|error| database_error("cannot read peer", error))?;
    statement
        .query_row(params![id, project], peer_row)
        .optional()
        .map_err(|error| database_error("cannot read peer", error))
}

pub(crate) fn set_activity(database: &Connection, peer_id: &str, text: &str) -> Result<()> {
    let activity = normalize_activity(text)?;
    let now = now_ms()?;
    let mut statement = database
        .prepare_cached("UPDATE peers SET activity = ?1, last_seen_at = ?2 WHERE id = ?3")
        .map_err(|error| database_error("cannot record activity", error))?;
    statement
        .execute(params![activity, now, peer_id])
        .map_err(|error| database_error("cannot record activity", error))?;
    Ok(())
}

pub(crate) fn store_message(
    database: &Connection,
    project: &str,
    from: &mut Session,
    target: Target<'_>,
    text: &str,
    reply_to: Option<&str>,
) -> Result<PublicMessage> {
    let body = normalize_message_text(text)?;
    // Recipient resolution, withdrawal checks, reply validation and the insert
    // share one immediate transaction so a concurrent withdrawal has one outcome.
    let transaction = Transaction::new_unchecked(database, TransactionBehavior::Immediate)
        .map_err(|error| database_error("cannot start send transaction", error))?;
    let prev_seen = from.last_seen_at;
    let message = match store_message_in_tx(&transaction, project, from, target, body, reply_to) {
        Ok(message) => message,
        Err(error) => {
            from.last_seen_at = prev_seen;
            return Err(error);
        }
    };
    if let Err(error) = transaction.commit() {
        from.last_seen_at = prev_seen;
        return Err(database_error("cannot store message", error));
    }
    Ok(message)
}

pub(crate) fn store_message_in_tx(
    database: &Connection,
    project: &str,
    from: &mut Session,
    target: Target<'_>,
    text: &str,
    reply_to: Option<&str>,
) -> Result<PublicMessage> {
    let body = normalize_message_text(text)?;
    let recipient_id = resolve_target_id(database, project, target)?;
    let reply = match reply_to {
        Some(reply_to) => {
            let target = get_message(database, project, reply_to)?
                .ok_or_else(|| Error::new("reply target not found in this project"))?;
            if target.recipient != from.id || target.sender != recipient_id {
                return Err(Error::new(
                    "a reply must target a message received from the selected peer",
                ));
            }
            Some(target.id)
        }
        None => None,
    };
    insert_message(database, project, from, &recipient_id, body, reply)
}

pub(crate) fn reply_to_message(
    database: &Connection,
    project: &str,
    from: &mut Session,
    message_id: &str,
    text: &str,
) -> Result<PublicMessage> {
    let body = normalize_message_text(text)?;
    let transaction = Transaction::new_unchecked(database, TransactionBehavior::Immediate)
        .map_err(|error| database_error("cannot start reply transaction", error))?;
    let prev_seen = from.last_seen_at;
    let message = match reply_to_message_in_tx(&transaction, project, from, message_id, body) {
        Ok(message) => message,
        Err(error) => {
            from.last_seen_at = prev_seen;
            return Err(error);
        }
    };
    if let Err(error) = transaction.commit() {
        from.last_seen_at = prev_seen;
        return Err(database_error("cannot store reply", error));
    }
    Ok(message)
}

pub(crate) fn reply_to_message_in_tx(
    database: &Connection,
    project: &str,
    from: &mut Session,
    message_id: &str,
    text: &str,
) -> Result<PublicMessage> {
    let body = normalize_message_text(text)?;
    // The original must be addressed to the caller in this project, which also
    // yields the stable peer ID of its sender as the reply recipient.
    let original =
        get_received_message(database, project, &from.id, message_id)?.ok_or_else(|| {
            Error::new("reply target is not a message received by this session in this project")
        })?;
    ensure_active_peer_id(database, project, &original.sender)?;
    insert_message(
        database,
        project,
        from,
        &original.sender,
        body,
        Some(original.id),
    )
}

fn ensure_active_peer_id(database: &Connection, project: &str, id: &str) -> Result<String> {
    let value = require_id(id)?;
    let mut statement = database
        .prepare_cached("SELECT withdrawn FROM peers WHERE id = ?1 AND project = ?2")
        .map_err(|error| database_error("cannot read peer", error))?;
    let Some(withdrawn) = statement
        .query_row(params![value, project], |row| row.get::<_, i64>(0))
        .optional()
        .map_err(|error| database_error("cannot read peer", error))?
    else {
        return Err(Error::new("peer not found in this project"));
    };
    if withdrawn != 0 {
        return Err(Error::new("peer has withdrawn from this project"));
    }
    Ok(value.to_owned())
}

fn resolve_target_id(database: &Connection, project: &str, target: Target<'_>) -> Result<String> {
    match target {
        Target::Id(id) => ensure_active_peer_id(database, project, id),
        Target::Positional {
            selector,
            harness: None,
        } => {
            // A generated peer ID has precedence and never falls through to a
            // title, including a missing, foreign or withdrawn ID.
            if is_generated_peer_id(selector) {
                return ensure_active_peer_id(database, project, selector);
            }
            Ok(resolve_title(database, project, selector, None)?.id)
        }
        Target::Positional {
            selector,
            harness: Some(harness),
        } => Ok(resolve_title(database, project, selector, Some(harness))?.id),
    }
}

fn resolve_title(
    database: &Connection,
    project: &str,
    selector: &str,
    harness: Option<Harness>,
) -> Result<Peer> {
    let title = normalize_title(selector)?;
    // Fetch at most one more than can be shown so ambiguity stays bounded; an
    // unbounded count is never needed to refuse the send.
    let limit = (MAX_AMBIGUOUS_CHOICES + 1) as i64;
    let mut peers = match harness {
        Some(harness) => {
            let mut statement = database
                .prepare_cached(
                    "SELECT p.id, p.name, p.worktree, p.activity, p.last_seen_at, p.withdrawn,
                            b.harness, b.title
                       FROM peers p
                       JOIN native_bindings b
                         ON b.peer_id = p.id AND b.project = p.project AND b.worktree = p.worktree
                      WHERE p.project = ?1 AND p.withdrawn = 0 AND b.title = ?2
                        AND b.harness = ?3
                      ORDER BY p.created_at ASC, p.rowid ASC LIMIT ?4",
                )
                .map_err(|error| database_error("cannot read peers", error))?;
            let rows = statement
                .query_map(params![project, title, harness.as_str(), limit], peer_row)
                .map_err(|error| database_error("cannot read peers", error))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|error| database_error("cannot read peers", error))?
        }
        None => {
            let mut statement = database
                .prepare_cached(
                    "SELECT p.id, p.name, p.worktree, p.activity, p.last_seen_at, p.withdrawn,
                            b.harness, b.title
                       FROM peers p
                       JOIN native_bindings b
                         ON b.peer_id = p.id AND b.project = p.project AND b.worktree = p.worktree
                      WHERE p.project = ?1 AND p.withdrawn = 0 AND b.title = ?2
                      ORDER BY p.created_at ASC, p.rowid ASC LIMIT ?3",
                )
                .map_err(|error| database_error("cannot read peers", error))?;
            let rows = statement
                .query_map(params![project, title, limit], peer_row)
                .map_err(|error| database_error("cannot read peers", error))?;
            rows.collect::<rusqlite::Result<Vec<_>>>()
                .map_err(|error| database_error("cannot read peers", error))?
        }
    };
    match peers.len() {
        1 => Ok(peers.remove(0)),
        0 => {
            let harness = harness
                .map(|harness| format!(" for harness {}", harness.as_str()))
                .unwrap_or_default();
            Err(Error::new(format!(
                "no enrolled session titled \"{}\" in this project{harness}",
                escape_diagnostic(title)
            )))
        }
        _ => Err(ambiguous_title(&peers)),
    }
}

fn ambiguous_title(peers: &[Peer]) -> Error {
    let mut message =
        "title matches multiple enrolled sessions in this project; use a peer ID or --harness:"
            .to_owned();
    for peer in peers.iter().take(MAX_AMBIGUOUS_CHOICES) {
        let harness = peer.harness.map(Harness::as_str).unwrap_or("unknown");
        let title = peer.title.as_deref().unwrap_or_default();
        message.push_str(&format!(
            "\n  {} harness={} worktree=\"{}\" title=\"{}\"",
            escape_diagnostic(&peer.id),
            harness,
            escape_diagnostic(&peer.worktree),
            escape_diagnostic(title)
        ));
    }
    if peers.len() > MAX_AMBIGUOUS_CHOICES {
        message.push_str("\n  ... and more");
    }
    Error::new(message)
}

fn escape_diagnostic(text: &str) -> String {
    let mut escaped = String::new();
    for character in text.chars() {
        if escaped.len() >= MAX_DIAGNOSTIC_CHARS {
            escaped.push('…');
            break;
        }
        match character {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            character if character.is_control() => {
                escaped.push_str(&format!("\\u{{{:x}}}", character as u32));
            }
            character => escaped.push(character),
        }
    }
    escaped
}

fn insert_message(
    database: &Connection,
    project: &str,
    from: &mut Session,
    to: &str,
    text: &str,
    reply_to: Option<String>,
) -> Result<PublicMessage> {
    let now = now_ms()?;
    let id = new_id("m")?;
    let from_display = from.enrollment.sender_display_name();
    let mut statement = database
        .prepare_cached(
            "INSERT INTO messages (id, project, sender, recipient, text, reply_to, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .map_err(|error| database_error("cannot store message", error))?;
    statement
        .execute(params![id, project, &from.id, to, text, reply_to, now])
        .map_err(|error| database_error("cannot store message", error))?;
    if now.saturating_sub(from.last_seen_at) >= LAST_SEEN_REFRESH_MS {
        let mut seen = database
            .prepare_cached("UPDATE peers SET last_seen_at = ?1 WHERE id = ?2")
            .map_err(|error| database_error("cannot record session activity", error))?;
        seen.execute(params![now, &from.id])
            .map_err(|error| database_error("cannot record session activity", error))?;
        from.last_seen_at = now;
    }
    Ok(PublicMessage {
        id,
        from: from.id.clone(),
        to: to.to_owned(),
        text: text.to_owned(),
        reply_to,
        created_at: now,
        from_display,
    })
}

pub(crate) fn withdraw(database: &Connection, project: &str, peer_id: &str) -> Result<()> {
    let transaction = Transaction::new_unchecked(database, TransactionBehavior::Immediate)
        .map_err(|error| database_error("cannot start withdrawal transaction", error))?;
    withdraw_in_tx(&transaction, project, peer_id)?;
    transaction
        .commit()
        .map_err(|error| database_error("cannot withdraw session", error))
}

pub(crate) fn withdraw_in_tx(database: &Connection, project: &str, peer_id: &str) -> Result<()> {
    let peer_id = require_id(peer_id)?;
    let mut statement = database
        .prepare_cached("UPDATE peers SET withdrawn = 1 WHERE id = ?1 AND project = ?2")
        .map_err(|error| database_error("cannot withdraw session", error))?;
    let changed = statement
        .execute(params![peer_id, project])
        .map_err(|error| database_error("cannot withdraw session", error))?;
    if changed == 0 {
        return Err(Error::new("peer not found in this project"));
    }
    Ok(())
}

fn withdraw_stale_peers_before(
    database: &Connection,
    project: &str,
    cutoff_ms: i64,
) -> Result<usize> {
    let mut statement = database
        .prepare_cached(
            "UPDATE peers SET withdrawn = 1, activity = NULL
              WHERE project = ?1 AND withdrawn = 0 AND last_seen_at < ?2",
        )
        .map_err(|error| database_error("cannot prune stale sessions", error))?;
    statement
        .execute(params![project, cutoff_ms])
        .map_err(|error| database_error("cannot prune stale sessions", error))
}

pub(crate) fn prune_stale_peers(
    database: &Connection,
    project: &str,
    older_than_days: u64,
) -> Result<Pruned> {
    if !(1..=MAX_STALE_PEER_DAYS).contains(&older_than_days) {
        return Err(Error::usage(format!(
            "prune --days must be between 1 and {MAX_STALE_PEER_DAYS}"
        )));
    }
    let now = now_ms()?;
    let ttl_ms = i64::try_from(older_than_days)
        .unwrap_or(i64::MAX / MS_PER_DAY)
        .saturating_mul(MS_PER_DAY);
    let cutoff = now.saturating_sub(ttl_ms);
    let transaction = Transaction::new_unchecked(database, TransactionBehavior::Immediate)
        .map_err(|error| database_error("cannot start prune transaction", error))?;
    let pruned = withdraw_stale_peers_before(&transaction, project, cutoff)?;
    transaction
        .commit()
        .map_err(|error| database_error("cannot prune stale sessions", error))?;
    Ok(Pruned {
        pruned,
        older_than_days,
    })
}

pub(crate) fn touch_if_stale_read(database: &Connection, session: &mut Session) -> Result<bool> {
    if session.withdrawn {
        return Ok(false);
    }
    let now = now_ms()?;
    if now.saturating_sub(session.last_seen_at) < STALE_READ_REFRESH_MS {
        return Ok(false);
    }
    let mut statement = database
        .prepare_cached("UPDATE peers SET last_seen_at = ?1 WHERE id = ?2")
        .map_err(|error| database_error("cannot refresh session timestamp", error))?;
    statement
        .execute(params![now, &session.id])
        .map_err(|error| database_error("cannot refresh session timestamp", error))?;
    session.last_seen_at = now;
    Ok(true)
}

pub(crate) fn bind_native(
    database: &Connection,
    project: &str,
    worktree: &str,
    peer_id: &str,
    identity: &NativeIdentity,
) -> Result<i64> {
    validate_identity(identity)?;
    let peer_id = require_id(peer_id)?;
    let transaction = Transaction::new_unchecked(database, TransactionBehavior::Immediate)
        .map_err(|error| database_error("cannot start native bind transaction", error))?;
    let peer = transaction
        .query_row(
            "SELECT worktree, enrollment, withdrawn FROM peers WHERE id = ?1 AND project = ?2",
            params![peer_id, project],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()
        .map_err(|error| database_error("cannot read peer", error))?
        .ok_or_else(|| Error::new("peer not found in this project"))?;
    if peer.0 != worktree {
        return Err(Error::new(
            "native binding worktree does not match the enrolled peer",
        ));
    }
    if peer.1 != "named" {
        return Err(Error::new(
            "operator enrollment cannot bind a native session",
        ));
    }
    if peer.2 != 0 {
        return Err(Error::new("peer has withdrawn from this project"));
    }

    let existing = transaction
        .query_row(
            "SELECT project, worktree, peer_id, revision FROM native_bindings
              WHERE harness = ?1 AND store = ?2 AND session = ?3",
            params![
                identity.harness.as_str(),
                identity.store.as_str(),
                identity.session.as_str()
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .optional()
        .map_err(|error| database_error("cannot read native binding", error))?;
    if let Some((bound_project, bound_worktree, bound_peer, revision)) = existing {
        if bound_project != project || bound_worktree != worktree || bound_peer != peer_id {
            return Err(Error::new(
                "native session is already bound to a different peer, project or worktree",
            ));
        }
        transaction
            .commit()
            .map_err(|error| database_error("cannot read native binding", error))?;
        return Ok(revision);
    }

    let bound_to_peer: Option<i64> = transaction
        .query_row(
            "SELECT 1 FROM native_bindings WHERE peer_id = ?1",
            params![peer_id],
            |row| row.get(0),
        )
        .optional()
        .map_err(|error| database_error("cannot read native binding", error))?;
    if bound_to_peer.is_some() {
        return Err(Error::new(
            "peer is already bound to a different native session",
        ));
    }

    let now = now_ms()?;
    transaction
        .execute(
            "INSERT INTO native_bindings
               (harness, store, session, project, worktree, peer_id, title, revision,
                created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, 0, ?7, ?7)",
            params![
                identity.harness.as_str(),
                identity.store.as_str(),
                identity.session.as_str(),
                project,
                worktree,
                peer_id,
                now
            ],
        )
        .map_err(|error| database_error("cannot bind native session", error))?;
    transaction
        .commit()
        .map_err(|error| database_error("cannot bind native session", error))?;
    Ok(0)
}

pub(crate) fn observe_native(
    database: &Connection,
    project: &str,
    worktree: &str,
    peer_id: &str,
    observation: &NativeObservation,
) -> Result<i64> {
    validate_identity(&observation.identity)?;
    let title = match observation.title.as_deref() {
        Some(title) => Some(normalize_title(title)?),
        None => None,
    };
    let peer_id = require_id(peer_id)?;
    let transaction = Transaction::new_unchecked(database, TransactionBehavior::Immediate)
        .map_err(|error| database_error("cannot start native observe transaction", error))?;
    let binding = transaction
        .query_row(
            "SELECT project, worktree, peer_id, revision FROM native_bindings
              WHERE harness = ?1 AND store = ?2 AND session = ?3",
            params![
                observation.identity.harness.as_str(),
                observation.identity.store.as_str(),
                observation.identity.session.as_str()
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                ))
            },
        )
        .optional()
        .map_err(|error| database_error("cannot read native binding", error))?
        .ok_or_else(|| Error::new("native session is not bound; run native bind first"))?;
    if binding.0 != project || binding.1 != worktree || binding.2 != peer_id {
        return Err(Error::new(
            "native observation does not match the bound peer, project or worktree",
        ));
    }
    let peer = transaction
        .query_row(
            "SELECT enrollment, withdrawn FROM peers WHERE id = ?1 AND project = ?2",
            params![peer_id, project],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()
        .map_err(|error| database_error("cannot read peer", error))?
        .ok_or_else(|| Error::new("peer not found in this project"))?;
    if peer.0 != "named" {
        return Err(Error::new(
            "operator enrollment cannot observe native metadata",
        ));
    }
    if peer.1 != 0 {
        return Err(Error::new("peer has withdrawn from this project"));
    }
    if observation.if_revision != binding.3 {
        return Err(Error::new(format!(
            "native observation revision {} is stale; current revision is {}",
            observation.if_revision, binding.3
        )));
    }
    let revision = binding
        .3
        .checked_add(1)
        .ok_or_else(|| Error::new("native binding revision overflow"))?;
    let now = now_ms()?;
    transaction
        .execute(
            "UPDATE native_bindings
                SET title = ?1, revision = ?2, updated_at = ?3
              WHERE harness = ?4 AND store = ?5 AND session = ?6",
            params![
                title,
                revision,
                now,
                observation.identity.harness.as_str(),
                observation.identity.store.as_str(),
                observation.identity.session.as_str()
            ],
        )
        .map_err(|error| database_error("cannot observe native session", error))?;
    transaction
        .commit()
        .map_err(|error| database_error("cannot observe native session", error))?;
    Ok(revision)
}

pub(crate) fn get_received_message(
    database: &Connection,
    project: &str,
    recipient: &str,
    id: &str,
) -> Result<Option<Message>> {
    let message = get_message(database, project, id)?;
    Ok(message.filter(|message| message.recipient == recipient))
}

pub(crate) fn messages_after(
    database: &Connection,
    project: &str,
    recipient: &str,
    after: i64,
    limit: usize,
) -> Result<Vec<Message>> {
    let mut statement = database
        .prepare_cached(
            "SELECT m.seq, m.id, m.sender, m.recipient, m.text, m.reply_to, m.created_at,
                    CASE WHEN p.enrollment = 'operator' THEN 'operatore' ELSE NULL END
               FROM messages m
               LEFT JOIN peers p ON p.id = m.sender AND p.project = m.project
              WHERE m.project = ?1 AND m.recipient = ?2 AND m.seq > ?3
              ORDER BY m.seq ASC LIMIT ?4",
        )
        .map_err(|error| database_error("cannot read messages", error))?;
    let rows = statement
        .query_map(
            params![project, recipient, after, limit as i64],
            message_row,
        )
        .map_err(|error| database_error("cannot read messages", error))?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|error| database_error("cannot read messages", error))
}

fn get_message(database: &Connection, project: &str, id: &str) -> Result<Option<Message>> {
    let value = require_id(id)?;
    let mut statement = database
        .prepare_cached(
            "SELECT m.seq, m.id, m.sender, m.recipient, m.text, m.reply_to, m.created_at,
                    CASE WHEN p.enrollment = 'operator' THEN 'operatore' ELSE NULL END
               FROM messages m
               LEFT JOIN peers p ON p.id = m.sender AND p.project = m.project
              WHERE m.id = ?1 AND m.project = ?2",
        )
        .map_err(|error| database_error("cannot read message", error))?;
    statement
        .query_row(params![value, project], message_row)
        .optional()
        .map_err(|error| database_error("cannot read message", error))
}

fn peer_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Peer> {
    let harness = row.get::<_, Option<String>>(6)?;
    let harness = match harness {
        Some(harness) => Some(Harness::from_stored(&harness).ok_or_else(|| {
            rusqlite::Error::InvalidColumnType(6, "harness".to_owned(), Type::Text)
        })?),
        None => None,
    };
    Ok(Peer {
        id: row.get(0)?,
        name: row.get(1)?,
        worktree: row.get(2)?,
        activity: row.get(3)?,
        last_seen_at: row.get(4)?,
        harness,
        title: row.get(7)?,
    })
}

fn message_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<Message> {
    Ok(Message {
        seq: row.get(0)?,
        id: row.get(1)?,
        sender: row.get(2)?,
        recipient: row.get(3)?,
        text: row.get(4)?,
        reply_to: row.get(5)?,
        created_at: row.get(6)?,
        from_display: row.get(7)?,
    })
}

pub(crate) fn state_directory() -> Result<PathBuf> {
    if let Some(configured) = std::env::var_os("XDG_STATE_HOME").filter(|value| !value.is_empty()) {
        let base = PathBuf::from(configured);
        if !base.is_absolute() {
            return Err(Error::new("XDG_STATE_HOME must be an absolute path"));
        }
        return Ok(base.join("project-comms"));
    }
    let Some(home) = std::env::var_os("HOME").filter(|value| !value.is_empty()) else {
        return Err(Error::new("home directory is not set"));
    };
    let base = PathBuf::from(home);
    if !base.is_absolute() {
        return Err(Error::new("home directory is not absolute"));
    }
    Ok(base.join(".local").join("state").join("project-comms"))
}

fn sidecar(file: &Path, suffix: &str) -> PathBuf {
    let mut name = file.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn inspect_existing(file: &Path, uid: u32, label: &str) -> Result<()> {
    match fs::symlink_metadata(file) {
        Ok(metadata) => assert_private_file(&metadata, uid, label),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Error::new(format!("cannot inspect {label}: {error}"))),
    }
}

fn open_database_file(file: &Path, uid: u32) -> Result<()> {
    // O_NOFOLLOW fails closed if the path was swapped for a symlink. The window
    // between this handle and SQLite's own open stays inside the OS account.
    let opened = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags(OFlags::NOFOLLOW.bits() as i32)
        .open(file)
        .map_err(|error| Error::new(format!("cannot open state database: {error}")))?;
    let metadata = opened
        .metadata()
        .map_err(|error| Error::new(format!("cannot inspect state database: {error}")))?;
    assert_private_file(&metadata, uid, "state database")
}

fn assert_private_directory(metadata: &fs::Metadata, uid: u32, label: &str) -> Result<()> {
    if metadata.file_type().is_symlink() {
        return Err(Error::new(format!(
            "{label} is a symbolic link; refusing to use it"
        )));
    }
    if !metadata.is_dir() {
        return Err(Error::new(format!(
            "{label} is not a directory; refusing to use it"
        )));
    }
    assert_owned(metadata, uid, label)?;
    assert_private_mode(metadata, label)
}

fn assert_private_file(metadata: &fs::Metadata, uid: u32, label: &str) -> Result<()> {
    if metadata.file_type().is_symlink() {
        return Err(Error::new(format!(
            "{label} is a symbolic link; refusing to use it"
        )));
    }
    if !metadata.is_file() {
        return Err(Error::new(format!(
            "{label} is not a regular file; refusing to use it"
        )));
    }
    assert_owned(metadata, uid, label)?;
    assert_private_mode(metadata, label)
}

fn assert_owned(metadata: &fs::Metadata, uid: u32, label: &str) -> Result<()> {
    if metadata.uid() != uid {
        return Err(Error::new(format!(
            "{label} is owned by another user; refusing to use it"
        )));
    }
    Ok(())
}

fn assert_private_mode(metadata: &fs::Metadata, label: &str) -> Result<()> {
    let mode = metadata.mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(Error::new(format!(
            "{label} permissions are too open (0{mode:03o}); refusing to change them"
        )));
    }
    Ok(())
}

fn setup(database: &mut Connection, preflight_state: StoreState, already_wal: bool) -> Result<()> {
    database
        .busy_timeout(SETUP_TIMEOUT)
        .map_err(|error| database_error("cannot configure state database", error))?;
    // The read-only preflight already refused foreign and future databases. If
    // it observed a blank file, re-check inside the write connection so a store
    // initialized by a concurrent process is adopted rather than initialized twice.
    if matches!(preflight_state, StoreState::Blank) {
        match inspect(database)? {
            StoreState::Owned => {}
            StoreState::Blank => create_schema(database)?,
        }
    }
    if !already_wal {
        enable_wal(database)?;
    }
    // WAL + synchronous = NORMAL is process-crash safe and avoids per-commit
    // fdatasync overhead while keeping the exact on-disk schema unchanged.
    // Skip redundant full WAL checkpoints + fsync/unlink on every short-lived
    // connection close; SQLite still auto-checkpoints on WAL size threshold.
    let _ = database.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, true);
    database
        .execute_batch(
            "PRAGMA synchronous = NORMAL;
             PRAGMA temp_store = MEMORY;
             PRAGMA cache_size = -16000;",
        )
        .map_err(|error| database_error("cannot configure state database", error))
}

fn enable_wal(database: &Connection) -> Result<()> {
    let deadline = Instant::now() + SETUP_TIMEOUT;
    // Concurrent first opens can race the journal-mode switch; retry while busy.
    loop {
        match database.query_row("PRAGMA journal_mode = WAL", params![], |row| {
            row.get::<_, String>(0)
        }) {
            Ok(mode) if mode == "wal" => return Ok(()),
            Ok(_) => return Err(Error::new("cannot put the state database into WAL mode")),
            Err(error) if is_busy(&error) && Instant::now() < deadline => {
                std::thread::sleep(RETRY_DELAY);
            }
            Err(error) => return Err(database_error("cannot initialize state database", error)),
        }
    }
}

fn create_schema(database: &mut Connection) -> Result<()> {
    let transaction = database
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|error| database_error("cannot initialize state database", error))?;
    // Another process may have initialized the database while this one waited
    // for the write lock, so identity and schema are re-checked inside the
    // transaction. A store without our identity marker that already holds any
    // entry is a foreign unversioned schema.
    match inspect_snapshot(&transaction)? {
        StoreState::Owned => {}
        StoreState::Blank => {
            for &(_, _, statement) in SCHEMA {
                transaction
                    .execute_batch(statement)
                    .map_err(|error| database_error("cannot initialize state database", error))?;
            }
            transaction
                .pragma_update(None, "application_id", APPLICATION_ID)
                .map_err(|error| database_error("cannot initialize state database", error))?;
            transaction
                .pragma_update(None, "user_version", SCHEMA_VERSION)
                .map_err(|error| database_error("cannot initialize state database", error))?;
        }
    }
    transaction
        .commit()
        .map_err(|error| database_error("cannot initialize state database", error))
}

enum StoreState {
    Blank,
    Owned,
}

fn inspect(database: &Connection) -> Result<StoreState> {
    // One read transaction keeps identity, version and schema in one snapshot,
    // so concurrent initialization cannot mix states into a false refusal.
    let transaction = database
        .unchecked_transaction()
        .map_err(|error| database_error("cannot inspect state database", error))?;
    let state = inspect_snapshot(&transaction)?;
    transaction
        .commit()
        .map_err(|error| database_error("cannot inspect state database", error))?;
    Ok(state)
}

fn inspect_snapshot(database: &Connection) -> Result<StoreState> {
    let application: i64 = database
        .query_row("PRAGMA application_id", params![], |row| row.get(0))
        .map_err(|error| database_error("cannot read state database identity", error))?;
    let version: i64 = database
        .query_row("PRAGMA user_version", params![], |row| row.get(0))
        .map_err(|error| database_error("cannot read state database schema version", error))?;
    if application == i64::from(APPLICATION_ID) {
        if version != SCHEMA_VERSION {
            return Err(unsupported_version(version));
        }
        if !schema_matches(database, SCHEMA)? {
            return Err(incompatible_schema());
        }
        return Ok(StoreState::Owned);
    }
    if application != 0 || version != 0 {
        return Err(Error::new(
            "state database belongs to another application; refusing to use it",
        ));
    }
    if has_schema_entries(database)? {
        return Err(Error::new(
            "state database has an unversioned schema; refusing to use it",
        ));
    }
    Ok(StoreState::Blank)
}

fn schema_matches(database: &Connection, expected: &[(&str, &str, &str)]) -> Result<bool> {
    // Every object we own is listed verbatim. SQLite reserves the "sqlite_"
    // prefix for its own entries, so excluding that prefix cannot hide a user
    // object, and GLOB has no underscore wildcard.
    let mut statement = database
        .prepare(
            "SELECT type, name, sql FROM sqlite_schema
              WHERE sql IS NOT NULL AND name NOT GLOB 'sqlite_*'",
        )
        .map_err(|error| database_error("cannot read the state database schema", error))?;
    let rows = statement
        .query_map(params![], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .map_err(|error| database_error("cannot read the state database schema", error))?;
    let stored = rows
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(|error| database_error("cannot read the state database schema", error))?;
    Ok(stored.len() == expected.len()
        && expected.iter().all(|expected| {
            stored.iter().any(|row| {
                row.0.as_str() == expected.0
                    && row.1.as_str() == expected.1
                    && row.2.as_str() == expected.2
            })
        }))
}

fn has_schema_entries(database: &Connection) -> Result<bool> {
    let exists: i64 = database
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema)",
            params![],
            |row| row.get(0),
        )
        .map_err(|error| database_error("cannot inspect state database schema", error))?;
    Ok(exists != 0)
}

fn preflight(file: &Path) -> Result<StoreState> {
    // Read-only with NOFOLLOW: identity and schema are checked before any
    // read-write open, so an unknown database is never recovered or switched to
    // WAL. SQLite may create WAL sidecars while reading a WAL-mode database.
    let database = Connection::open_with_flags(
        file,
        OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_NO_MUTEX
            | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(|error| Error::new(format!("cannot inspect state database: {error}")))?;
    database
        .busy_timeout(SETUP_TIMEOUT)
        .map_err(|error| database_error("cannot configure state database", error))?;
    inspect(&database)
}

fn unsupported_version(version: i64) -> Error {
    Error::new(format!(
        "state database schema version {version} is not supported; refusing to use it"
    ))
}

fn incompatible_schema() -> Error {
    Error::new("state database schema is incompatible; refusing to use it")
}

fn is_busy(error: &rusqlite::Error) -> bool {
    let rusqlite::Error::SqliteFailure(code, _) = error else {
        return false;
    };
    matches!(
        code.code,
        rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
    )
}

fn database_error(context: &str, error: rusqlite::Error) -> Error {
    Error::new(format!("{context}: {error}"))
}

fn normalize_name(name: &str) -> Result<&str> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(Error::usage("--name must not be empty"));
    }
    if trimmed.encode_utf16().count() > MAX_NAME_LENGTH {
        return Err(Error::usage(format!(
            "--name is too long (max {MAX_NAME_LENGTH} characters)"
        )));
    }
    Ok(trimmed)
}

fn normalize_activity(text: &str) -> Result<Option<&str>> {
    if text.len() > MAX_ACTIVITY_BYTES {
        return Err(Error::usage(format!(
            "--text is too long (max {MAX_ACTIVITY_BYTES} bytes)"
        )));
    }
    Ok(if text.is_empty() { None } else { Some(text) })
}

fn normalize_message_text(text: &str) -> Result<&str> {
    if text.is_empty() {
        return Err(Error::usage("message text must not be empty"));
    }
    if text.len() > MAX_TEXT_BYTES {
        return Err(Error::usage(format!(
            "message text is too long (max {MAX_TEXT_BYTES} bytes)"
        )));
    }
    Ok(text)
}

fn normalize_title(title: &str) -> Result<&str> {
    if title.is_empty() {
        return Err(Error::usage("session title must not be empty"));
    }
    if title.len() > MAX_TITLE_BYTES {
        return Err(Error::usage(format!(
            "session title is too long (max {MAX_TITLE_BYTES} bytes)"
        )));
    }
    Ok(title)
}

fn validate_identity(identity: &NativeIdentity) -> Result<()> {
    for (label, value) in [
        ("store", identity.store.as_str()),
        ("session", identity.session.as_str()),
    ] {
        if value.is_empty() {
            return Err(Error::usage(format!(
                "native identity {label} must not be empty"
            )));
        }
        if value.len() > MAX_ID_LENGTH {
            return Err(Error::usage(format!(
                "native identity {label} is too long (max {MAX_ID_LENGTH} bytes)"
            )));
        }
        if value.chars().any(char::is_control) {
            return Err(Error::usage(format!(
                "native identity {label} must not contain control characters"
            )));
        }
    }
    Ok(())
}

fn require_token(token: &str) -> Result<&str> {
    if token.len() < 16 || token.len() > MAX_TOKEN_LENGTH {
        return Err(Error::new("invalid session token"));
    }
    Ok(token)
}

fn require_id(id: &str) -> Result<&str> {
    if id.is_empty() || id.len() > MAX_ID_LENGTH {
        return Err(Error::new("invalid peer or message id"));
    }
    Ok(id)
}

pub(crate) fn is_generated_peer_id(value: &str) -> bool {
    // new_id("p") encodes 16 random bytes as exactly 22 base64url characters;
    // only A, Q, g and w can carry the final two-bit group.
    let Some(rest) = value.strip_prefix("p_") else {
        return false;
    };
    let bytes = rest.as_bytes();
    bytes.len() == 22
        && bytes.iter().all(|byte| BASE64URL.contains(byte))
        && matches!(bytes[21], b'A' | b'Q' | b'g' | b'w')
}

fn now_ms() -> Result<i64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::new("system clock is before the Unix epoch"))?;
    Ok(elapsed.as_millis() as i64)
}

fn new_token() -> Result<String> {
    Ok(base64url(&random_bytes::<32>()?))
}

fn new_id(prefix: &str) -> Result<String> {
    Ok(format!("{prefix}_{}", base64url(&random_bytes::<16>()?)))
}

fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(|_| Error::new("cannot obtain secure randomness"))?;
    Ok(bytes)
}

fn hash_token(token: &str) -> String {
    hex(&Sha256::digest(token.as_bytes()))
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        text.push(HEX[(byte >> 4) as usize] as char);
        text.push(HEX[(byte & 0x0f) as usize] as char);
    }
    text
}

fn base64url(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let first = u32::from(chunk[0]);
        let second = u32::from(chunk.get(1).copied().unwrap_or(0));
        let third = u32::from(chunk.get(2).copied().unwrap_or(0));
        let bits = (first << 16) | (second << 8) | third;
        encoded.push(BASE64URL[(bits >> 18) as usize & 63] as char);
        encoded.push(BASE64URL[(bits >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            encoded.push(BASE64URL[(bits >> 6) as usize & 63] as char);
        }
        if chunk.len() > 2 {
            encoded.push(BASE64URL[bits as usize & 63] as char);
        }
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok<T>(result: Result<T>) -> T {
        match result {
            Ok(value) => value,
            Err(error) => panic!("unexpected store error: {}", error.message),
        }
    }

    fn test_db() -> Connection {
        let conn = Connection::open_in_memory().expect("open in-memory db");
        conn.execute_batch(&format!(
            "{PEERS_TABLE};\n{PEERS_INDEX};\n{MESSAGES_TABLE};\n{MESSAGES_INDEX};\n{NATIVE_BINDINGS_TABLE};\n{NATIVE_BINDINGS_INDEX};"
        ))
        .expect("init schema");
        conn
    }

    #[test]
    fn prune_and_join_withdraw_stale_peers_while_preserving_messages() {
        let db = test_db();
        let project = "/tmp/test-project";
        let worktree = "/tmp/test-project";
        let old_tok = ok(create_session(
            &db,
            project,
            worktree,
            Enrollment::Named("old"),
        ));
        let fresh_tok = ok(create_session(
            &db,
            project,
            worktree,
            Enrollment::Named("fresh"),
        ));
        let mut old_sess = ok(authenticate(&db, &old_tok, project));
        let fresh_sess = ok(authenticate(&db, &fresh_tok, project));

        let mut sender = fresh_sess.clone();
        ok(store_message(
            &db,
            project,
            &mut sender,
            Target::Id(&old_sess.id),
            "durable body",
            None,
        ));

        let ten_days_ago = ok(now_ms()) - 10 * MS_PER_DAY;
        db.execute(
            "UPDATE peers SET last_seen_at = ?1 WHERE id = ?2",
            params![ten_days_ago, &old_sess.id],
        )
        .unwrap();

        assert!(prune_stale_peers(&db, project, 0).is_err());

        let res = ok(prune_stale_peers(&db, project, 7));
        assert_eq!(res.pruned, 1);
        assert_eq!(res.older_than_days, 7);
        let active = ok(list_peers(&db, project));
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].id, fresh_sess.id);

        let replayed = ok(messages_after(&db, project, &old_sess.id, 0, PAGE_SIZE));
        assert_eq!(replayed.len(), 1);
        assert_eq!(replayed[0].text, "durable body");

        let old2_tok = ok(create_session(
            &db,
            project,
            worktree,
            Enrollment::Named("old2"),
        ));
        let old2_sess = ok(authenticate(&db, &old2_tok, project));
        let eight_days_ago = ok(now_ms()) - 8 * MS_PER_DAY;
        db.execute(
            "UPDATE peers SET last_seen_at = ?1 WHERE id = ?2",
            params![eight_days_ago, &old2_sess.id],
        )
        .unwrap();
        let _new_tok = ok(create_session(
            &db,
            project,
            worktree,
            Enrollment::Named("newest"),
        ));
        let active2 = ok(list_peers(&db, project));
        assert_eq!(active2.len(), 2);
        assert!(active2.iter().all(|p| p.id != old2_sess.id));

        old_sess.withdrawn = true;
        assert!(!ok(touch_if_stale_read(&db, &mut old_sess)));
        let mut active_sess = ok(authenticate(&db, &fresh_tok, project));
        assert!(!ok(touch_if_stale_read(&db, &mut active_sess)));
        active_sess.last_seen_at = ok(now_ms()) - (STALE_READ_REFRESH_MS + 1000);
        assert!(ok(touch_if_stale_read(&db, &mut active_sess)));
    }
}
