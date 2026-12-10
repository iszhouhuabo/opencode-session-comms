// Local IPC for project-comms: one serial server per Git project speaking a
// framed, versioned JSON protocol over a private Unix stream socket.
//
// Trust model: the state directory is owned by this OS account and is 0700, the
// socket is 0600, and enrollment is an explicit act by that account. This is
// same-account trust, not per-process isolation. The direct CLI remains the
// compatibility and rollback path; it does not provide isolation either.
//
// Socket and lock names are derived from the canonical Git common directory,
// so linked worktrees share one endpoint and separate clones do not, while all
// projects still share the one XDG SQLite database.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rusqlite::{Connection, Transaction, TransactionBehavior};
use rustix::event::{PollFd, PollFlags, poll};
use rustix::fs::{FlockOperation, Mode, OFlags, flock};
use rustix::process::{geteuid, umask};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::follow::Follow;
use crate::project::{self, Project};
use crate::store::{
    self, Enrollment, Error, Harness, Peer, PeerView, PublicMessage, Result, Session, Target,
};

const PROTOCOL_VERSION: u32 = 1;
const MAX_REQUEST_BYTES: usize = 128 * 1024;
const MAX_REPLY_BYTES: usize = 1024 * 1024;
const RESPONSE_OVERHEAD: usize = 512;
const IO_TIMEOUT: Duration = Duration::from_secs(10);
const KEEP_ALIVE_IDLE_TIMEOUT: Duration = Duration::from_secs(2);
const DEADLINE_REARM_SLACK: Duration = Duration::from_millis(50);
const MAX_KEEP_ALIVE_FRAMES: usize = 10_000;
const MAX_TOKEN_FILE_BYTES: u64 = 4096;
const PEER_LIMIT: usize = 512;
const MAX_AUTH_CACHE_ENTRIES: usize = 1024;
const MAX_PEERS_REPLY_CACHE_ENTRIES: usize = 64;
const MAX_INBOX_CACHE_ENTRIES: usize = 64;
const MAX_INBOX_CACHE_BYTES: usize = 4 * 1024 * 1024;
const MAX_CACHED_REPLY_BYTES: usize = 256 * 1024;
const MAX_BATCH_ITEMS: usize = 64;
const MAX_BATCH_PEERS: usize = 8;
// Fixed-length names keep the derived paths bounded: 16 digest bytes (32 hex
// characters) plus a constant prefix and suffix.
const IPC_NAME_PREFIX: &str = "ipc-";
const IPC_DIGEST_BYTES: usize = 16;
// struct sockaddr_un::sun_path is 108 bytes including the trailing NUL.
const MAX_SOCKET_PATH_BYTES: usize = 107;

static SHUTDOWN: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_shutdown(_signal: i32) {
    SHUTDOWN.store(true, Ordering::SeqCst);
}

fn install_signal_handlers() {
    unsafe extern "C" {
        fn signal(sig: i32, handler: extern "C" fn(i32)) -> usize;
    }
    const SIGINT: i32 = 2;
    const SIGTERM: i32 = 15;
    SHUTDOWN.store(false, Ordering::SeqCst);
    // SAFETY: handle_shutdown only performs an async-signal-safe atomic store.
    // Linux poll(2) is never restarted by SA_RESTART, so the server wakes on EINTR.
    unsafe {
        let _ = signal(SIGINT, handle_shutdown);
        let _ = signal(SIGTERM, handle_shutdown);
    }
}

struct SocketCleanup {
    path: PathBuf,
    dev: u64,
    ino: u64,
}

impl Drop for SocketCleanup {
    fn drop(&mut self) {
        if let Ok(metadata) = fs::symlink_metadata(&self.path)
            && metadata.file_type().is_socket()
            && metadata.dev() == self.dev
            && metadata.ino() == self.ino
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

// Shared naming contract with the client and the test writer:
//   <XDG_STATE_HOME>/project-comms/ipc-<32 hex>.sock
//   <XDG_STATE_HOME>/project-comms/ipc-<32 hex>.lock
// where the digest is the first 16 bytes of SHA-256 over the canonical Git
// common directory. Both the server and every client derive it identically.
struct IpcPaths {
    socket: PathBuf,
    lock: PathBuf,
}

fn ipc_paths(project: &str) -> Result<IpcPaths> {
    let directory = store::state_directory()?;
    Ok(ipc_paths_in(&directory, project))
}

fn ipc_paths_in(directory: &Path, project: &str) -> IpcPaths {
    let digest = project_digest(project);
    IpcPaths {
        socket: directory.join(format!("{IPC_NAME_PREFIX}{digest}.sock")),
        lock: directory.join(format!("{IPC_NAME_PREFIX}{digest}.lock")),
    }
}

fn project_digest(project: &str) -> String {
    let digest = Sha256::digest(project.as_bytes());
    let mut name = String::with_capacity(IPC_DIGEST_BYTES * 2);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for byte in &digest[..IPC_DIGEST_BYTES] {
        let byte = *byte;
        name.push(HEX[(byte >> 4) as usize] as char);
        name.push(HEX[(byte & 0x0f) as usize] as char);
    }
    name
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Op {
    Join,
    Peers,
    Activity,
    Send,
    Inbox,
    Reply,
    Withdraw,
    Batch,
}

impl Op {
    fn is_write(self) -> bool {
        matches!(
            self,
            Self::Join | Self::Activity | Self::Send | Self::Reply | Self::Withdraw
        )
    }
}

// One flat request shape keeps deny_unknown_fields effective: serde does not
// reliably reject unknown fields inside internally tagged enums. Each operation
// validates exactly which optional fields it accepts in dispatch().
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    version: u32,
    op: Op,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    operator: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    peer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    harness: Option<Harness>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    positional: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reply_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    keep_alive: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    requests: Option<Vec<Request>>,
}

impl Request {
    fn new(op: Op) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            op,
            name: None,
            operator: None,
            token: None,
            peer: None,
            harness: None,
            positional: None,
            text: None,
            reply_to: None,
            after: None,
            message: None,
            keep_alive: None,
            requests: None,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchInput {
    #[serde(default)]
    version: Option<u32>,
    op: Op,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    operator: Option<bool>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    peer: Option<String>,
    #[serde(default)]
    harness: Option<Harness>,
    #[serde(default)]
    positional: Option<bool>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    reply_to: Option<String>,
    #[serde(default)]
    after: Option<String>,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Response {
    version: u32,
    ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    capability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    peer: Option<PeerView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    peers: Option<Vec<PeerView>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message: Option<PublicMessage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    messages: Option<Vec<PublicMessage>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    more: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    withdrawn: Option<bool>,
}

impl Response {
    fn base() -> Self {
        Self {
            version: PROTOCOL_VERSION,
            ok: true,
            error: None,
            capability: None,
            peer: None,
            peers: None,
            message: None,
            messages: None,
            cursor: None,
            more: None,
            withdrawn: None,
        }
    }

    fn failure(context: &str) -> Self {
        Self {
            ok: false,
            error: Some(context.to_owned()),
            ..Self::base()
        }
    }

    fn capability(capability: String) -> Self {
        Self {
            capability: Some(capability),
            ..Self::base()
        }
    }

    fn peer(peer: PeerView) -> Self {
        Self {
            peer: Some(peer),
            ..Self::base()
        }
    }

    fn message(message: PublicMessage) -> Self {
        Self {
            message: Some(message),
            ..Self::base()
        }
    }

    fn withdrawn() -> Self {
        Self {
            withdrawn: Some(true),
            ..Self::base()
        }
    }
}

// Bounded in-memory caches for the single-threaded IPC server. Every entry is
// invalidated whenever SQLite's PRAGMA data_version changes (external direct
// CLI writes) or on local mutations inside serve(). Plaintext tokens are never
// stored; auth entries are keyed strictly by SHA-256 digests.
struct ServerState {
    data_version: i64,
    auth_cache: HashMap<[u8; 32], Session>,
    roster_cache: Option<Vec<Peer>>,
    peers_reply_cache: HashMap<String, Vec<u8>>,
    inbox_cache: HashMap<(String, Option<String>), Vec<u8>>,
    inbox_cache_bytes: usize,
    scratch: Vec<u8>,
}

impl ServerState {
    fn new(database: &Connection) -> Result<Self> {
        Ok(Self {
            data_version: store::data_version(database)?,
            auth_cache: HashMap::new(),
            roster_cache: None,
            peers_reply_cache: HashMap::new(),
            inbox_cache: HashMap::new(),
            inbox_cache_bytes: 0,
            scratch: Vec::with_capacity(4096),
        })
    }

    fn sync_version(&mut self, database: &Connection) -> Result<()> {
        let current = store::data_version(database)?;
        if current != self.data_version {
            self.data_version = current;
            self.invalidate_all();
        }
        Ok(())
    }

    fn invalidate_all(&mut self) {
        self.auth_cache.clear();
        self.roster_cache = None;
        self.peers_reply_cache.clear();
        self.clear_inbox_cache();
    }

    fn clear_inbox_cache(&mut self) {
        self.inbox_cache.clear();
        self.inbox_cache_bytes = 0;
    }

    fn cache_auth(&mut self, digest: [u8; 32], session: Session) {
        if self.auth_cache.len() >= MAX_AUTH_CACHE_ENTRIES {
            self.auth_cache.clear();
        }
        self.auth_cache.insert(digest, session);
    }

    fn cache_peers_reply(&mut self, self_id: String, payload: Vec<u8>) {
        if payload.len() > MAX_CACHED_REPLY_BYTES {
            return;
        }
        if self.peers_reply_cache.len() >= MAX_PEERS_REPLY_CACHE_ENTRIES {
            self.peers_reply_cache.clear();
        }
        self.peers_reply_cache.insert(self_id, payload);
    }

    fn cache_inbox(&mut self, key: (String, Option<String>), payload: Vec<u8>) {
        if payload.len() > MAX_CACHED_REPLY_BYTES {
            return;
        }
        if self.inbox_cache.len() >= MAX_INBOX_CACHE_ENTRIES
            || self.inbox_cache_bytes + payload.len() > MAX_INBOX_CACHE_BYTES
        {
            self.clear_inbox_cache();
        }
        self.inbox_cache_bytes += payload.len();
        self.inbox_cache.insert(key, payload);
    }
}

// Server entry point: bind the canonical project, take that project's lock and
// serve connections serially with an absolute deadline per frame.
pub(crate) fn serve() -> Result<()> {
    let project = project::resolve()?;
    let directory = store::state_directory()?;
    // Validate every ancestor that already exists before prepare_database can
    // create directories or open the database. A missing tail is allowed only
    // when the deepest existing parent is trusted.
    validate_existing_ancestor_chain(&directory)?;
    let paths = ipc_paths_in(&directory, &project.project);
    // The socket name is fixed-length, but the state directory is not. Refuse
    // an unusable sun_path before any write.
    check_socket_path(&paths.socket)?;

    let database_path = store::prepare_database()?;
    // prepare_database may have created the missing tail with umask 077.
    // Revalidate the now-complete chain and the final private directory.
    validate_parent_chain(&directory)?;
    let uid = geteuid().as_raw();
    let directory_metadata = fs::symlink_metadata(&directory)
        .map_err(|_| Error::new("cannot inspect the state directory"))?;
    assert_private_directory(&directory_metadata, uid, "state directory")?;

    // The per-project lock is held for the whole server lifetime and its inode
    // is never unlinked, so a second server for this project cannot create a
    // split brain. Other projects share the database but not this lock.
    let _lock = acquire_lock(&paths.lock, uid)?;
    let database = store::open(&database_path)?;
    let (listener, cleanup) = bind_listener(&paths.socket, uid)?;
    let _cleanup = cleanup;
    let mut state = ServerState::new(&database)?;

    install_signal_handlers();

    loop {
        if SHUTDOWN.load(Ordering::SeqCst) {
            store::checkpoint(&database);
            return Ok(());
        }
        let mut fds = [PollFd::new(&listener, PollFlags::IN)];
        match poll(&mut fds, None) {
            Ok(0) => continue,
            Ok(_) => {
                if SHUTDOWN.load(Ordering::SeqCst) {
                    store::checkpoint(&database);
                    return Ok(());
                }
                match listener.accept() {
                    Ok((stream, _address)) => {
                        if let Err(error) =
                            serve_connection(stream, &database, &project, &mut state)
                        {
                            let mut stderr = io::stderr().lock();
                            let _ = writeln!(stderr, "project-comms: serve: {}", error.message);
                        }
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => return Err(Error::new("cannot accept an IPC connection")),
                }
            }
            Err(rustix::io::Errno::INTR) => continue,
            Err(_) => return Err(Error::new("cannot wait for an IPC connection")),
        }
    }
}

fn acquire_lock(path: &Path, uid: u32) -> Result<File> {
    let directory = path
        .parent()
        .ok_or_else(|| Error::new("server lock file has no parent directory"))?;
    validate_parent_chain(directory)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .mode(0o600)
        .custom_flags((OFlags::NOFOLLOW | OFlags::CLOEXEC).bits() as i32)
        .open(path)
        .map_err(|_| Error::new("cannot open the server lock file"))?;
    let metadata = file
        .metadata()
        .map_err(|_| Error::new("cannot inspect the server lock file"))?;
    assert_private_regular(&metadata, uid, "server lock file")?;
    flock(&file, FlockOperation::NonBlockingLockExclusive).map_err(|error| {
        if error.kind() == io::ErrorKind::WouldBlock {
            Error::new("another project-comms server is already running for this project")
        } else {
            Error::new("cannot lock the project-comms state")
        }
    })?;
    Ok(file)
}

fn bind_listener(path: &Path, uid: u32) -> Result<(UnixListener, SocketCleanup)> {
    let directory = path
        .parent()
        .ok_or_else(|| Error::new("IPC socket has no parent directory"))?;
    let directory_metadata = fs::symlink_metadata(directory)
        .map_err(|_| Error::new("cannot inspect the state directory"))?;
    validate_parent_chain(directory)?;
    assert_private_directory(&directory_metadata, uid, "state directory")?;

    check_socket_path(path)?;

    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() {
                return Err(Error::new(
                    "IPC socket path is a symbolic link; refusing to use it",
                ));
            }
            if !metadata.file_type().is_socket() {
                return Err(Error::new(
                    "IPC socket path exists and is not a socket; refusing to replace it",
                ));
            }
            if metadata.uid() != uid {
                return Err(Error::new(
                    "IPC socket is owned by another user; refusing to replace it",
                ));
            }
            let mode = metadata.mode() & 0o777;
            if mode != 0o600 {
                return Err(Error::new(
                    "IPC socket permissions are not 0600; refusing to replace it",
                ));
            }
            // The singleton lock is held, so a compliant server cannot own this
            // socket. Remove only the validated private stale socket.
            fs::remove_file(path).map_err(|_| Error::new("cannot remove the stale IPC socket"))?;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(Error::new("cannot inspect the IPC socket path")),
    }

    // A fresh socket must be 0600. umask is process-wide, so set it only around
    // the bind and restore it immediately.
    let previous = umask(Mode::from_bits_truncate(0o177));
    let bound = UnixListener::bind(path);
    umask(previous);
    let listener = bound.map_err(|_| Error::new("cannot bind the IPC socket"))?;

    // Verify the filesystem object itself. Do not compare it with fstat of the
    // listener: the socket inode on disk is the authority for permissions.
    let metadata =
        fs::symlink_metadata(path).map_err(|_| Error::new("cannot inspect the IPC socket"))?;
    if !metadata.file_type().is_socket() {
        return Err(Error::new("IPC socket path is not a socket"));
    }
    if metadata.uid() != uid {
        return Err(Error::new("IPC socket is not owned by this user"));
    }
    let mode = metadata.mode() & 0o777;
    if mode != 0o600 {
        return Err(Error::new("IPC socket permissions are not 0600"));
    }
    let cleanup = SocketCleanup {
        path: path.to_path_buf(),
        dev: metadata.dev(),
        ino: metadata.ino(),
    };
    Ok((listener, cleanup))
}

struct FramedStream {
    stream: UnixStream,
    buf: [u8; 8192],
    pos: usize,
    len: usize,
    read_timeout_default: bool,
    write_timeout_default: bool,
}

impl FramedStream {
    fn new(stream: UnixStream) -> Result<Self> {
        stream
            .set_read_timeout(Some(IO_TIMEOUT))
            .map_err(|_| Error::new("cannot arm the connection deadline"))?;
        stream
            .set_write_timeout(Some(IO_TIMEOUT))
            .map_err(|_| Error::new("cannot arm the connection deadline"))?;
        Ok(Self {
            stream,
            buf: [0u8; 8192],
            pos: 0,
            len: 0,
            read_timeout_default: true,
            write_timeout_default: true,
        })
    }

    fn read_exact_or_eof(
        &mut self,
        out: &mut [u8],
        deadline: Instant,
        allow_clean_eof: bool,
    ) -> Result<bool> {
        let mut offset = 0usize;
        while offset < out.len() {
            if self.pos < self.len {
                let avail = (self.len - self.pos).min(out.len() - offset);
                out[offset..offset + avail].copy_from_slice(&self.buf[self.pos..self.pos + avail]);
                self.pos += avail;
                offset += avail;
                continue;
            }
            let remaining = remaining_deadline(deadline)?;
            if !self.read_timeout_default
                || remaining <= IO_TIMEOUT.saturating_sub(DEADLINE_REARM_SLACK)
            {
                self.stream
                    .set_read_timeout(Some(remaining))
                    .map_err(|_| Error::new("cannot arm the connection deadline"))?;
                self.read_timeout_default = false;
            }
            let needed = out.len() - offset;
            if needed >= self.buf.len() {
                match self.stream.read(&mut out[offset..]) {
                    Ok(0) => {
                        if allow_clean_eof && offset == 0 {
                            return Ok(false);
                        }
                        return Err(Error::new("connection closed before the message completed"));
                    }
                    Ok(read) => offset += read,
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                        if allow_clean_eof && offset == 0 && SHUTDOWN.load(Ordering::SeqCst) {
                            return Ok(false);
                        }
                        continue;
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                        ) =>
                    {
                        if allow_clean_eof && offset == 0 {
                            return Ok(false);
                        }
                        return Err(Error::new("connection timed out"));
                    }
                    Err(_) => return Err(Error::new("cannot read from the connection")),
                }
            } else {
                match self.stream.read(&mut self.buf) {
                    Ok(0) => {
                        if allow_clean_eof && offset == 0 {
                            return Ok(false);
                        }
                        return Err(Error::new("connection closed before the message completed"));
                    }
                    Ok(read) => {
                        self.pos = 0;
                        self.len = read;
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                        if allow_clean_eof && offset == 0 && SHUTDOWN.load(Ordering::SeqCst) {
                            return Ok(false);
                        }
                        continue;
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                        ) =>
                    {
                        if allow_clean_eof && offset == 0 {
                            return Ok(false);
                        }
                        return Err(Error::new("connection timed out"));
                    }
                    Err(_) => return Err(Error::new("cannot read from the connection")),
                }
            }
        }
        Ok(true)
    }

    fn read_frame_into(
        &mut self,
        maximum: usize,
        deadline: Instant,
        allow_clean_eof: bool,
        payload: &mut Vec<u8>,
    ) -> Result<bool> {
        let mut header = [0u8; 4];
        if !self.read_exact_or_eof(&mut header, deadline, allow_clean_eof)? {
            return Ok(false);
        }
        let length = u32::from_be_bytes(header) as usize;
        if length == 0 || length > maximum {
            return Err(Error::new("invalid message length"));
        }
        payload.resize(length, 0);
        self.read_exact_or_eof(payload, deadline, false)?;
        Ok(true)
    }

    fn write_all(&mut self, buffer: &[u8], deadline: Instant) -> Result<()> {
        let mut offset = 0usize;
        while offset < buffer.len() {
            let remaining = remaining_deadline(deadline)?;
            if !self.write_timeout_default
                || remaining <= IO_TIMEOUT.saturating_sub(DEADLINE_REARM_SLACK)
            {
                self.stream
                    .set_write_timeout(Some(remaining))
                    .map_err(|_| Error::new("cannot arm the connection deadline"))?;
                self.write_timeout_default = false;
            }
            match self.stream.write(&buffer[offset..]) {
                Ok(0) => return Err(Error::new("connection closed before the reply completed")),
                Ok(written) => offset += written,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    return Err(Error::new("connection timed out"));
                }
                Err(_) => return Err(Error::new("cannot write to the connection")),
            }
        }
        Ok(())
    }

    fn write_frame(&mut self, payload: &[u8], deadline: Instant) -> Result<()> {
        if payload.is_empty() || payload.len() > u32::MAX as usize {
            return Err(Error::new("invalid message length"));
        }
        let header = (payload.len() as u32).to_be_bytes();
        if payload.len() <= 4096 {
            let mut combined = [0u8; 4100];
            combined[..4].copy_from_slice(&header);
            combined[4..4 + payload.len()].copy_from_slice(payload);
            return self.write_all(&combined[..4 + payload.len()], deadline);
        }
        self.write_all(&header, deadline)?;
        self.write_all(payload, deadline)
    }
}

fn serve_connection(
    stream: UnixStream,
    database: &Connection,
    project: &Project,
    state: &mut ServerState,
) -> Result<()> {
    let mut framed = FramedStream::new(stream)?;
    let mut frames = 0usize;
    let mut payload = Vec::with_capacity(512);
    loop {
        let first = frames == 0;
        if !first && (SHUTDOWN.load(Ordering::SeqCst) || frames >= MAX_KEEP_ALIVE_FRAMES) {
            return Ok(());
        }
        let timeout = if first {
            IO_TIMEOUT
        } else {
            KEEP_ALIVE_IDLE_TIMEOUT
        };
        let deadline = Instant::now() + timeout;
        if !framed.read_frame_into(MAX_REQUEST_BYTES, deadline, !first, &mut payload)? {
            return Ok(());
        }
        frames += 1;

        let request: Request = match serde_json::from_slice(&payload) {
            Ok(request) => request,
            Err(_) => {
                let response = Response::failure("invalid request");
                return write_response(&mut framed, &response, deadline);
            }
        };
        let keep_alive = request.keep_alive == Some(true);
        let token = request.token.clone();
        match dispatch_top(database, project, state, request) {
            Ok(reply_bytes) => write_raw_response(&mut framed, &reply_bytes, deadline)?,
            Err(error) => {
                let response = Response::failure(&redact(&error.message, token.as_deref()));
                write_response(&mut framed, &response, deadline)?;
            }
        }
        if !keep_alive {
            return Ok(());
        }
    }
}

fn write_response(stream: &mut FramedStream, response: &Response, deadline: Instant) -> Result<()> {
    let payload = serde_json::to_vec(response).map_err(|_| Error::new("cannot encode response"))?;
    write_raw_response(stream, &payload, deadline)
}

fn write_raw_response(stream: &mut FramedStream, payload: &[u8], deadline: Instant) -> Result<()> {
    if payload.len() > MAX_REPLY_BYTES {
        let fallback = serde_json::to_vec(&Response::failure("reply exceeds the protocol limit"))
            .map_err(|_| Error::new("cannot encode response"))?;
        return stream.write_frame(&fallback, deadline);
    }
    stream.write_frame(payload, deadline)
}

fn encode_response(response: &Response) -> Result<Vec<u8>> {
    serde_json::to_vec(response).map_err(|_| Error::new("cannot encode response"))
}

fn dispatch_top(
    database: &Connection,
    project: &Project,
    state: &mut ServerState,
    request: Request,
) -> Result<Vec<u8>> {
    if request.version != PROTOCOL_VERSION {
        return Err(Error::new("unsupported protocol version"));
    }
    state.sync_version(database)?;
    if request.op == Op::Batch {
        return dispatch_batch(database, project, state, request);
    }
    dispatch_single(database, project, state, request, false)
}

fn dispatch_batch(
    database: &Connection,
    project: &Project,
    state: &mut ServerState,
    request: Request,
) -> Result<Vec<u8>> {
    let Request {
        version: _,
        op: _,
        name,
        operator,
        token,
        peer,
        harness,
        positional,
        text,
        reply_to,
        after,
        message,
        keep_alive: _,
        requests,
    } = request;
    reject(&name, "name")?;
    reject(&operator, "operator")?;
    reject(&token, "token")?;
    reject(&peer, "peer")?;
    reject(&harness, "harness")?;
    reject(&positional, "positional")?;
    reject(&text, "text")?;
    reject(&reply_to, "replyTo")?;
    reject(&after, "after")?;
    reject(&message, "message")?;
    let items = require(requests, "batch requires requests")?;
    if items.is_empty() || items.len() > MAX_BATCH_ITEMS {
        return Err(Error::usage(format!(
            "batch requests must contain 1 to {MAX_BATCH_ITEMS} items"
        )));
    }
    if items.iter().any(|item| item.op == Op::Batch) {
        return Err(Error::usage("nested batch requests are not allowed"));
    }

    let has_writes = items.iter().any(|item| item.op.is_write());
    let mut out = Vec::with_capacity((items.len() * 192).min(MAX_REPLY_BYTES) + 64);
    out.extend_from_slice(b"{\"version\":1,\"ok\":true,\"results\":[");

    if has_writes {
        let transaction = Transaction::new_unchecked(database, TransactionBehavior::Immediate)
            .map_err(|_| Error::new("cannot start batch transaction"))?;
        // Re-check PRAGMA data_version inside the IMMEDIATE transaction so a
        // concurrent direct-CLI write cannot race between sync_version and lock acquisition.
        let batch_result: Result<()> = (|| {
            state.sync_version(&transaction)?;
            for (index, item) in items.into_iter().enumerate() {
                let item_token = item.token.clone();
                let is_write = item.op.is_write();
                let reply = if item.version != PROTOCOL_VERSION {
                    encode_response(&Response::failure("unsupported protocol version"))?
                } else if is_write {
                    transaction
                        .execute_batch("SAVEPOINT pc_item")
                        .map_err(|_| Error::new("cannot start batch savepoint"))?;
                    match dispatch_single(&transaction, project, state, item, true) {
                        Ok(bytes) => {
                            transaction
                                .execute_batch("RELEASE SAVEPOINT pc_item")
                                .map_err(|_| Error::new("cannot release batch savepoint"))?;
                            bytes
                        }
                        Err(error) => {
                            transaction
                                .execute_batch(
                                    "ROLLBACK TO SAVEPOINT pc_item; RELEASE SAVEPOINT pc_item",
                                )
                                .map_err(|_| Error::new("cannot roll back batch savepoint"))?;
                            encode_response(&Response::failure(&redact(
                                &error.message,
                                item_token.as_deref(),
                            )))?
                        }
                    }
                } else {
                    match dispatch_single(&transaction, project, state, item, true) {
                        Ok(bytes) => bytes,
                        Err(error) => encode_response(&Response::failure(&redact(
                            &error.message,
                            item_token.as_deref(),
                        )))?,
                    }
                };
                let sep = usize::from(index > 0);
                if out.len() + sep + reply.len() + 4 > MAX_REPLY_BYTES {
                    return Err(Error::new("reply exceeds the protocol limit"));
                }
                if index > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(&reply);
            }
            transaction
                .commit()
                .map_err(|_| Error::new("cannot commit batch transaction"))
        })();
        if let Err(error) = batch_result {
            // Any rollback of the outer transaction invalidates all caches so
            // uncommitted reads or writes can never remain pinned in memory.
            state.invalidate_all();
            return Err(error);
        }
    } else {
        for (index, item) in items.into_iter().enumerate() {
            let item_token = item.token.clone();
            let reply = if item.version != PROTOCOL_VERSION {
                encode_response(&Response::failure("unsupported protocol version"))?
            } else {
                match dispatch_single(database, project, state, item, false) {
                    Ok(bytes) => bytes,
                    Err(error) => encode_response(&Response::failure(&redact(
                        &error.message,
                        item_token.as_deref(),
                    )))?,
                }
            };
            let sep = usize::from(index > 0);
            if out.len() + sep + reply.len() + 4 > MAX_REPLY_BYTES {
                return Err(Error::new("reply exceeds the protocol limit"));
            }
            if index > 0 {
                out.push(b',');
            }
            out.extend_from_slice(&reply);
        }
    }
    out.extend_from_slice(b"]}");
    Ok(out)
}

fn dispatch_single(
    database: &Connection,
    project: &Project,
    state: &mut ServerState,
    request: Request,
    in_tx: bool,
) -> Result<Vec<u8>> {
    let Request {
        version: _,
        op,
        name,
        operator,
        token,
        peer,
        harness,
        positional,
        text,
        reply_to,
        after,
        message,
        keep_alive: _,
        requests,
    } = request;
    reject(&requests, "requests")?;
    match op {
        Op::Join => {
            reject(&token, "token")?;
            reject(&peer, "peer")?;
            reject(&harness, "harness")?;
            reject(&positional, "positional")?;
            reject(&text, "text")?;
            reject(&reply_to, "replyTo")?;
            reject(&after, "after")?;
            reject(&message, "message")?;
            let enrollment = match (name.as_deref(), operator) {
                (Some(name), None) => Enrollment::Named(name),
                (None, Some(true)) => Enrollment::Operator,
                (Some(_), Some(_)) => {
                    return Err(Error::usage("join cannot combine name and operator"));
                }
                (_, Some(false)) => return Err(Error::usage("join operator flag must be true")),
                (None, None) => return Err(Error::usage("join requires NAME or operator")),
            };
            let capability =
                store::create_session(database, &project.project, &project.worktree, enrollment)?;
            state.invalidate_all();
            encode_response(&Response::capability(capability))
        }
        Op::Peers => {
            reject(&name, "name")?;
            reject(&operator, "operator")?;
            reject(&peer, "peer")?;
            reject(&harness, "harness")?;
            reject(&positional, "positional")?;
            reject(&text, "text")?;
            reject(&reply_to, "replyTo")?;
            reject(&message, "message")?;
            let (digest, mut session) =
                authenticate_peer(database, project, state, token.as_deref())?;
            if store::touch_if_stale_read(database, &mut session)? {
                state.cache_auth(digest, session.clone());
                state.roster_cache = None;
                state.peers_reply_cache.clear();
            }
            peers_response_bytes(database, project, state, &session.id, after.as_deref())
        }
        Op::Activity => {
            reject(&name, "name")?;
            reject(&operator, "operator")?;
            reject(&peer, "peer")?;
            reject(&harness, "harness")?;
            reject(&positional, "positional")?;
            reject(&reply_to, "replyTo")?;
            reject(&after, "after")?;
            reject(&message, "message")?;
            let (_digest, session) = authenticate_peer(database, project, state, token.as_deref())?;
            let text = require(text, "activity requires text")?;
            store::set_activity(database, &session.id, &text)?;
            state.invalidate_all();
            let updated = store::get_peer(database, &project.project, &session.id)?;
            encode_response(&Response::peer(store::peer_view(&updated, &session.id)))
        }
        Op::Send => {
            reject(&name, "name")?;
            reject(&operator, "operator")?;
            reject(&after, "after")?;
            reject(&message, "message")?;
            if positional == Some(false) {
                return Err(Error::usage("positional must be true when provided"));
            }
            let (digest, mut session) =
                authenticate_peer(database, project, state, token.as_deref())?;
            let prev_seen = session.last_seen_at;
            let peer = require(peer, "send requires PEER")?;
            let text = require(text, "send requires message text on stdin")?;
            let target = if harness.is_some() || positional == Some(true) {
                Target::Positional {
                    selector: &peer,
                    harness,
                }
            } else {
                Target::Id(&peer)
            };
            let stored = if in_tx {
                store::store_message_in_tx(
                    database,
                    &project.project,
                    &mut session,
                    target,
                    &text,
                    reply_to.as_deref(),
                )?
            } else {
                store::store_message(
                    database,
                    &project.project,
                    &mut session,
                    target,
                    &text,
                    reply_to.as_deref(),
                )?
            };
            state.clear_inbox_cache();
            if session.last_seen_at != prev_seen {
                state.cache_auth(digest, session);
                state.roster_cache = None;
                state.peers_reply_cache.clear();
            }
            encode_response(&Response::message(stored))
        }
        Op::Inbox => {
            reject(&name, "name")?;
            reject(&operator, "operator")?;
            reject(&peer, "peer")?;
            reject(&harness, "harness")?;
            reject(&positional, "positional")?;
            reject(&text, "text")?;
            reject(&reply_to, "replyTo")?;
            reject(&message, "message")?;
            let (digest, mut session) =
                authenticate_peer(database, project, state, token.as_deref())?;
            if store::touch_if_stale_read(database, &mut session)? {
                state.cache_auth(digest, session.clone());
                state.roster_cache = None;
                state.peers_reply_cache.clear();
            }
            inbox_response_bytes(database, project, state, &session.id, after)
        }
        Op::Reply => {
            reject(&name, "name")?;
            reject(&operator, "operator")?;
            reject(&peer, "peer")?;
            reject(&harness, "harness")?;
            reject(&positional, "positional")?;
            reject(&reply_to, "replyTo")?;
            reject(&after, "after")?;
            let (digest, mut session) =
                authenticate_peer(database, project, state, token.as_deref())?;
            let prev_seen = session.last_seen_at;
            let message = require(message, "reply requires MESSAGE")?;
            let text = require(text, "reply requires message text on stdin")?;
            let stored = if in_tx {
                store::reply_to_message_in_tx(
                    database,
                    &project.project,
                    &mut session,
                    &message,
                    &text,
                )?
            } else {
                store::reply_to_message(database, &project.project, &mut session, &message, &text)?
            };
            state.clear_inbox_cache();
            if session.last_seen_at != prev_seen {
                state.cache_auth(digest, session);
                state.roster_cache = None;
                state.peers_reply_cache.clear();
            }
            encode_response(&Response::message(stored))
        }
        Op::Withdraw => {
            reject(&name, "name")?;
            reject(&operator, "operator")?;
            reject(&peer, "peer")?;
            reject(&harness, "harness")?;
            reject(&positional, "positional")?;
            reject(&text, "text")?;
            reject(&reply_to, "replyTo")?;
            reject(&after, "after")?;
            reject(&message, "message")?;
            let (_digest, session) = authenticate_peer(database, project, state, token.as_deref())?;
            if in_tx {
                store::withdraw_in_tx(database, &project.project, &session.id)?;
            } else {
                store::withdraw(database, &project.project, &session.id)?;
            }
            state.invalidate_all();
            encode_response(&Response::withdrawn())
        }
        Op::Batch => Err(Error::usage("nested batch requests are not allowed")),
    }
}

fn authenticate_peer(
    database: &Connection,
    project: &Project,
    state: &mut ServerState,
    token: Option<&str>,
) -> Result<([u8; 32], Session)> {
    let token = token.ok_or_else(|| Error::new("authentication required"))?;
    let digest = store::token_hash_key(token)?;
    let session = if let Some(cached) = state.auth_cache.get(&digest) {
        cached.clone()
    } else {
        let loaded = store::authenticate_digest(database, &digest, &project.project)?;
        state.cache_auth(digest, loaded.clone());
        loaded
    };
    if session.withdrawn {
        return Err(Error::new("session has withdrawn from this project"));
    }
    Ok((digest, session))
}

fn peers_response_bytes(
    database: &Connection,
    project: &Project,
    state: &mut ServerState,
    self_id: &str,
    after: Option<&str>,
) -> Result<Vec<u8>> {
    if after.is_none() {
        if let Some(cached) = state.peers_reply_cache.get(self_id) {
            return Ok(cached.clone());
        }
        if state.roster_cache.is_none() {
            let (loaded, more) =
                store::list_peers_page(database, &project.project, None, PEER_LIMIT)?;
            if !more {
                state.roster_cache = Some(loaded);
            } else {
                return encode_peers_slice(&loaded, true, self_id, &mut state.scratch);
            }
        }
        let encoded = {
            let peers = state.roster_cache.as_deref().unwrap_or(&[]);
            encode_peers_slice(peers, false, self_id, &mut state.scratch)?
        };
        state.cache_peers_reply(self_id.to_owned(), encoded.clone());
        return Ok(encoded);
    }
    let (loaded, more) = store::list_peers_page(database, &project.project, after, PEER_LIMIT)?;
    encode_peers_slice(&loaded, more, self_id, &mut state.scratch)
}

fn encode_peers_slice(
    peers: &[Peer],
    db_more: bool,
    self_id: &str,
    scratch: &mut Vec<u8>,
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity((peers.len() * 192).min(MAX_REPLY_BYTES) + 64);
    out.extend_from_slice(b"{\"version\":1,\"ok\":true,\"peers\":[");
    let mut count = 0usize;
    let mut last_id: Option<&str> = None;
    let mut more = db_more;
    for peer in peers {
        scratch.clear();
        let view = store::peer_view(peer, self_id);
        serde_json::to_writer(&mut *scratch, &view)
            .map_err(|_| Error::new("cannot encode peer"))?;
        let sep = usize::from(count > 0);
        if out.len() + sep + scratch.len() + RESPONSE_OVERHEAD > MAX_REPLY_BYTES {
            more = true;
            break;
        }
        if count > 0 {
            out.push(b',');
        }
        out.extend_from_slice(scratch);
        last_id = Some(peer.id.as_str());
        count += 1;
    }
    if count == 0 && !peers.is_empty() {
        return Err(Error::new(
            "peer roster reply exceeds the protocol size limit",
        ));
    }
    out.extend_from_slice(b"]");
    if more && let Some(cursor) = last_id {
        out.extend_from_slice(b",\"cursor\":");
        serde_json::to_writer(&mut out, cursor).map_err(|_| Error::new("cannot encode cursor"))?;
    }
    out.extend_from_slice(if more {
        b",\"more\":true}"
    } else {
        b",\"more\":false}"
    });
    Ok(out)
}

fn inbox_response_bytes(
    database: &Connection,
    project: &Project,
    state: &mut ServerState,
    session_id: &str,
    after: Option<String>,
) -> Result<Vec<u8>> {
    let cache_key = (session_id.to_owned(), after.clone());
    if let Some(cached) = state.inbox_cache.get(&cache_key) {
        return Ok(cached.clone());
    }
    let cursor = match after {
        Some(message) => {
            store::get_received_message(database, &project.project, session_id, &message)?
                .ok_or_else(|| {
                    Error::new("cursor is not a message received by this session in this project")
                })?
                .seq
        }
        None => 0,
    };
    let messages = store::messages_after(
        database,
        &project.project,
        session_id,
        cursor,
        store::PAGE_SIZE + 1,
    )?;
    let page_has_more = messages.len() > store::PAGE_SIZE;
    let slice = &messages[..messages.len().min(store::PAGE_SIZE)];

    let mut out = Vec::with_capacity((slice.len() * 256).min(MAX_REPLY_BYTES) + 64);
    out.extend_from_slice(b"{\"version\":1,\"ok\":true,\"messages\":[");
    let mut count = 0usize;
    let mut last_id: Option<&str> = None;
    let mut more = page_has_more;
    for message in slice {
        state.scratch.clear();
        let view = message.public();
        serde_json::to_writer(&mut state.scratch, &view)
            .map_err(|_| Error::new("cannot encode message"))?;
        let sep = usize::from(count > 0);
        if out.len() + sep + state.scratch.len() + RESPONSE_OVERHEAD > MAX_REPLY_BYTES {
            more = true;
            break;
        }
        if count > 0 {
            out.push(b',');
        }
        out.extend_from_slice(&state.scratch);
        last_id = Some(message.id());
        count += 1;
    }
    if count == 0 && !slice.is_empty() {
        return Err(Error::new("inbox reply exceeds the protocol size limit"));
    }
    out.extend_from_slice(b"]");
    if let Some(cursor_id) = last_id {
        out.extend_from_slice(b",\"cursor\":");
        serde_json::to_writer(&mut out, cursor_id)
            .map_err(|_| Error::new("cannot encode cursor"))?;
    }
    out.extend_from_slice(if more {
        b",\"more\":true}"
    } else {
        b",\"more\":false}"
    });
    state.cache_inbox(cache_key, out.clone());
    Ok(out)
}

fn require<T>(value: Option<T>, message: &str) -> Result<T> {
    value.ok_or_else(|| Error::usage(message))
}

fn reject<T>(value: &Option<T>, field: &str) -> Result<()> {
    if value.is_some() {
        Err(Error::usage(format!("unexpected field {field}")))
    } else {
        Ok(())
    }
}

fn redact(message: &str, token: Option<&str>) -> String {
    match token {
        Some(token) if !token.is_empty() => message.replace(token, "[redacted]"),
        _ => message.to_owned(),
    }
}

// Client entry point for `project-comms ipc ...`.
pub(crate) fn client(arguments: &[String]) -> Result<()> {
    let Some(subcommand) = arguments.first().map(String::as_str) else {
        return Err(Error::usage(
            "ipc requires a subcommand: join, peers, activity, send, inbox, reply, withdraw, batch",
        ));
    };
    match subcommand {
        "join" => client_join(&arguments[1..]),
        "peers" => client_peers(&arguments[1..]),
        "activity" => client_activity(&arguments[1..]),
        "send" => client_send(&arguments[1..]),
        "inbox" => client_inbox(&arguments[1..]),
        "reply" => client_reply(&arguments[1..]),
        "withdraw" => client_withdraw(&arguments[1..]),
        "batch" => client_batch(&arguments[1..]),
        _ => Err(Error::usage(
            "ipc requires a subcommand: join, peers, activity, send, inbox, reply, withdraw, batch",
        )),
    }
}

fn client_join(args: &[String]) -> Result<()> {
    let mut request = Request::new(Op::Join);
    match args {
        [flag] if flag == "--operator" => request.operator = Some(true),
        [flag, name] if flag == "--name" => request.name = Some(name.clone()),
        [arg] if let Some(name) = arg.strip_prefix("--name=") => {
            request.name = Some(name.to_owned());
        }
        [name] if !name.starts_with('-') => request.name = Some(name.clone()),
        _ => {
            return Err(Error::usage(
                "ipc join takes NAME, --name NAME, or --operator",
            ));
        }
    }
    let project = project::resolve()?;
    let socket = validate_endpoint(&project)?;
    let mut stream = connect_validated(&socket)?;
    let response = exchange(&mut stream, &request)?;
    let capability = response
        .capability
        .ok_or_else(|| Error::new("server did not return a capability"))?;
    emit_line(&capability)
}

fn client_peers(args: &[String]) -> Result<()> {
    expect_no_arguments(args, "ipc peers")?;
    let project = project::resolve()?;
    let socket = validate_endpoint(&project)?;
    let token = read_token()?;
    let mut stream = connect_validated(&socket)?;
    let mut all = Vec::new();
    let mut after: Option<String> = None;
    loop {
        let mut request = Request::new(Op::Peers);
        request.token = Some(token.clone());
        request.after = after.clone();
        request.keep_alive = Some(true);
        let response = exchange(&mut stream, &request)?;
        all.extend(response.peers.unwrap_or_default());
        if response.more != Some(true) {
            return emit_json(&all);
        }
        let next = response
            .cursor
            .ok_or_else(|| Error::new("server truncated peer roster without a cursor"))?;
        if Some(&next) == after.as_ref() {
            return Err(Error::new("server peer roster cursor did not advance"));
        }
        after = Some(next);
    }
}

fn client_activity(args: &[String]) -> Result<()> {
    let text = match args {
        [flag, value] if flag == "--text" => value.clone(),
        [arg] if let Some(value) = arg.strip_prefix("--text=") => value.to_owned(),
        _ => return Err(Error::usage("ipc activity takes --text TEXT")),
    };
    let project = project::resolve()?;
    let socket = validate_endpoint(&project)?;
    let token = read_token()?;
    let mut stream = connect_validated(&socket)?;
    let mut request = Request::new(Op::Activity);
    request.token = Some(token);
    request.text = Some(text);
    let response = exchange(&mut stream, &request)?;
    emit_json(
        &response
            .peer
            .ok_or_else(|| Error::new("server did not return updated peer"))?,
    )
}

fn client_send(args: &[String]) -> Result<()> {
    let mut reply_to: Option<String> = None;
    let mut harness: Option<Harness> = None;
    let mut escaped = false;
    let mut index = 0usize;
    while index < args.len() {
        let arg = args[index].as_str();
        if arg == "--" {
            escaped = true;
            index += 1;
            break;
        }
        if arg == "--reply-to" {
            let Some(value) = args.get(index + 1) else {
                return Err(Error::usage("option --reply-to requires a value"));
            };
            reply_to = Some(value.clone());
            index += 2;
            continue;
        }
        if let Some(value) = arg.strip_prefix("--reply-to=") {
            reply_to = Some(value.to_owned());
            index += 1;
            continue;
        }
        if arg == "--harness" {
            let Some(value) = args.get(index + 1) else {
                return Err(Error::usage("option --harness requires a value"));
            };
            harness = Some(Harness::parse(value)?);
            index += 2;
            continue;
        }
        if let Some(value) = arg.strip_prefix("--harness=") {
            harness = Some(Harness::parse(value)?);
            index += 1;
            continue;
        }
        if arg.starts_with('-') {
            return Err(Error::usage(format!("unknown option {arg}")));
        }
        break;
    }
    let [peer] = &args[index..] else {
        return Err(Error::usage(
            "ipc send takes [--reply-to MESSAGE] [--harness HARNESS] [--] PEER",
        ));
    };
    if !escaped && peer.starts_with('-') {
        return Err(Error::usage("put -- before a TARGET that starts with '-'"));
    }
    if reply_to.is_some() && harness.is_some() {
        return Err(Error::usage(
            "ipc send cannot combine --reply-to and --harness",
        ));
    }
    // Validate the private endpoint before reading stdin or the bearer token,
    // and read stdin before connecting so slow or interactive stdin never stalls
    // the serial server or triggers its 10s IO_TIMEOUT.
    let project = project::resolve()?;
    let socket = validate_endpoint(&project)?;
    let text = read_stdin_text()?;
    let token = read_token()?;
    let mut stream = connect_validated(&socket)?;
    let mut request = Request::new(Op::Send);
    request.token = Some(token);
    request.peer = Some(peer.clone());
    request.text = Some(text);
    request.reply_to = reply_to;
    if harness.is_some() {
        request.harness = harness;
        request.positional = Some(true);
    } else if request.reply_to.is_none()
        && !store::is_generated_peer_id(peer)
        && !peer.starts_with("p_")
    {
        request.positional = Some(true);
    }
    let response = exchange(&mut stream, &request)?;
    emit_json(
        &response
            .message
            .ok_or_else(|| Error::new("server did not return the stored message"))?,
    )
}

fn client_inbox(args: &[String]) -> Result<()> {
    let mut follow = false;
    let mut after: Option<String> = None;
    let mut index = 0usize;
    while index < args.len() {
        let arg = args[index].as_str();
        if arg == "--follow" {
            follow = true;
            index += 1;
        } else if arg == "--after" {
            let Some(value) = args.get(index + 1) else {
                return Err(Error::usage("option --after requires a value"));
            };
            if after.is_some() {
                return Err(Error::usage("ipc inbox takes at most one AFTER cursor"));
            }
            after = Some(value.clone());
            index += 2;
        } else if let Some(value) = arg.strip_prefix("--after=") {
            if after.is_some() {
                return Err(Error::usage("ipc inbox takes at most one AFTER cursor"));
            }
            after = Some(value.to_owned());
            index += 1;
        } else if arg.starts_with('-') {
            return Err(Error::usage(format!("unknown option {arg}")));
        } else if after.is_none() {
            after = Some(arg.to_owned());
            index += 1;
        } else {
            return Err(Error::usage("ipc inbox takes [--follow] [AFTER]"));
        }
    }

    let project = project::resolve()?;
    let socket = validate_endpoint(&project)?;
    let token = read_token()?;
    let mut follower = if follow {
        Some(Follow::new(&store::database_path()?)?)
    } else {
        None
    };

    loop {
        if let Some(watcher) = &follower {
            watcher.check()?;
        }
        // Keep one connection across pages of a drain, then drop it before
        // blocking in follower.wait() so the serial server is never held open.
        {
            let mut stream = connect_validated(&socket)?;
            loop {
                let mut request = Request::new(Op::Inbox);
                request.token = Some(token.clone());
                request.after = after.clone();
                request.keep_alive = Some(true);
                let response = exchange(&mut stream, &request)?;
                for message in response.messages.unwrap_or_default() {
                    emit_json(&message)?;
                }
                if let Some(cursor) = response.cursor {
                    if response.more == Some(true) && Some(&cursor) == after.as_ref() {
                        return Err(Error::new("server inbox cursor did not advance"));
                    }
                    after = Some(cursor);
                } else if response.more == Some(true) {
                    return Err(Error::new("server truncated inbox without a cursor"));
                }
                if response.more != Some(true) {
                    break;
                }
            }
        }
        match &mut follower {
            Some(watcher) => watcher.wait()?,
            None => return Ok(()),
        }
    }
}

fn client_reply(args: &[String]) -> Result<()> {
    let [message] = args else {
        return Err(Error::usage("ipc reply takes exactly MESSAGE"));
    };
    let project = project::resolve()?;
    let socket = validate_endpoint(&project)?;
    let text = read_stdin_text()?;
    let token = read_token()?;
    let mut stream = connect_validated(&socket)?;
    let mut request = Request::new(Op::Reply);
    request.token = Some(token);
    request.message = Some(message.clone());
    request.text = Some(text);
    let response = exchange(&mut stream, &request)?;
    emit_json(
        &response
            .message
            .ok_or_else(|| Error::new("server did not return the stored message"))?,
    )
}

fn client_withdraw(args: &[String]) -> Result<()> {
    expect_no_arguments(args, "ipc withdraw")?;
    let project = project::resolve()?;
    let socket = validate_endpoint(&project)?;
    let token = read_token()?;
    let mut stream = connect_validated(&socket)?;
    let mut request = Request::new(Op::Withdraw);
    request.token = Some(token);
    exchange(&mut stream, &request)?;
    emit_line("{\"withdrawn\":true}")
}

#[derive(Deserialize)]
struct BatchReplyEnvelope {
    version: u32,
    ok: bool,
    #[serde(default)]
    error: Option<String>,
    #[serde(default)]
    results: Option<Vec<serde_json::Value>>,
}

fn read_bounded_line(reader: &mut impl BufRead, out: &mut Vec<u8>, limit: usize) -> Result<usize> {
    out.clear();
    let mut total = 0usize;
    loop {
        let available = reader
            .fill_buf()
            .map_err(|_| Error::new("cannot read batch request from stdin"))?;
        if available.is_empty() {
            return Ok(total);
        }
        let (consume, found_newline) = match available.iter().position(|&b| b == b'\n') {
            Some(pos) => (pos + 1, true),
            None => (available.len(), false),
        };
        if total + consume > limit {
            return Err(Error::new(
                "batch request line exceeds the protocol size limit",
            ));
        }
        out.extend_from_slice(&available[..consume]);
        reader.consume(consume);
        total += consume;
        if found_newline {
            return Ok(total);
        }
    }
}

fn client_batch(args: &[String]) -> Result<()> {
    expect_no_arguments(args, "ipc batch")?;
    let project = project::resolve()?;
    let socket = validate_endpoint(&project)?;
    let token = read_token()?;

    let stdin = io::stdin();
    let mut reader = BufReader::with_capacity(64 * 1024, stdin.lock());
    let mut stdout = io::BufWriter::with_capacity(64 * 1024, io::stdout().lock());
    let mut stream: Option<FramedStream> = None;
    let mut reply_buf = Vec::with_capacity(4096);
    let mut line_bytes = Vec::with_capacity(512);
    let mut pending: Vec<Request> = Vec::with_capacity(MAX_BATCH_ITEMS);
    let mut pending_bytes = 0usize;
    let mut pending_peers = 0usize;

    loop {
        let read = read_bounded_line(&mut reader, &mut line_bytes, MAX_REQUEST_BYTES)?;
        if read == 0 {
            if !pending.is_empty() {
                flush_batch(
                    &socket,
                    &mut stream,
                    &mut pending,
                    false,
                    &mut reply_buf,
                    &mut stdout,
                )?;
            }
            break;
        }
        let line = std::str::from_utf8(&line_bytes)
            .map_err(|_| Error::usage("batch request line must be valid UTF-8"))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed: BatchInput = serde_json::from_str(trimmed)
            .map_err(|_| Error::usage("invalid batch request JSON"))?;
        if parsed.op == Op::Batch {
            return Err(Error::usage("nested batch requests are not allowed"));
        }
        let token_for_req = if parsed.op == Op::Join {
            parsed.token
        } else {
            Some(parsed.token.unwrap_or_else(|| token.clone()))
        };
        let is_inbox = parsed.op == Op::Inbox;
        let is_peers = parsed.op == Op::Peers;
        let more_buffered = reader.buffer().contains(&b'\n');
        let request = Request {
            version: parsed.version.unwrap_or(PROTOCOL_VERSION),
            op: parsed.op,
            name: parsed.name,
            operator: parsed.operator,
            token: token_for_req,
            peer: parsed.peer,
            harness: parsed.harness,
            positional: parsed.positional,
            text: parsed.text,
            reply_to: parsed.reply_to,
            after: parsed.after,
            message: parsed.message,
            keep_alive: Some(more_buffered),
            requests: None,
        };
        // Inbox replies can be large (~30-256 KiB); send them as single frames
        // so the client streams raw reply bytes without JSON Value re-parsing.
        if is_inbox {
            if !pending.is_empty() {
                flush_batch(
                    &socket,
                    &mut stream,
                    &mut pending,
                    true,
                    &mut reply_buf,
                    &mut stdout,
                )?;
                pending_bytes = 0;
                pending_peers = 0;
            }
            pending.push(request);
            flush_batch(
                &socket,
                &mut stream,
                &mut pending,
                more_buffered,
                &mut reply_buf,
                &mut stdout,
            )?;
            if !more_buffered {
                stream = None;
                if stdout.flush().is_err() {
                    return Err(Error::closed());
                }
            }
            continue;
        }
        let est_bytes = trimmed.len() + token.len() + 96;
        if !pending.is_empty()
            && (pending.len() >= MAX_BATCH_ITEMS
                || pending_bytes + est_bytes > MAX_REQUEST_BYTES - 1024
                || (is_peers && pending_peers >= MAX_BATCH_PEERS))
        {
            flush_batch(
                &socket,
                &mut stream,
                &mut pending,
                true,
                &mut reply_buf,
                &mut stdout,
            )?;
            pending_bytes = 0;
            pending_peers = 0;
        }
        pending.push(request);
        pending_bytes += est_bytes;
        if is_peers {
            pending_peers += 1;
        }
        // Only group lines already buffered in stdin; interactive callers flush
        // immediately and close the socket before blocking on the next line so
        // the serial server is never held open across stdin pauses.
        if !more_buffered
            || pending.len() >= MAX_BATCH_ITEMS
            || pending_bytes >= MAX_REQUEST_BYTES - 2048
            || pending_peers >= MAX_BATCH_PEERS
        {
            flush_batch(
                &socket,
                &mut stream,
                &mut pending,
                more_buffered,
                &mut reply_buf,
                &mut stdout,
            )?;
            pending_bytes = 0;
            pending_peers = 0;
            if !more_buffered {
                stream = None;
                if stdout.flush().is_err() {
                    return Err(Error::closed());
                }
            }
        }
    }
    if stdout.flush().is_err() {
        return Err(Error::closed());
    }
    Ok(())
}

fn flush_batch(
    socket: &Path,
    stream: &mut Option<FramedStream>,
    pending: &mut Vec<Request>,
    keep_alive: bool,
    reply_buf: &mut Vec<u8>,
    stdout: &mut impl Write,
) -> Result<()> {
    if pending.len() == 1 {
        let mut single = pending.pop().unwrap();
        let retryable = !single.op.is_write();
        single.keep_alive = if keep_alive { Some(true) } else { None };
        let payload =
            serde_json::to_vec(&single).map_err(|_| Error::new("cannot encode request"))?;
        if payload.len() > MAX_REQUEST_BYTES {
            return Err(Error::new("request exceeds the protocol size limit"));
        }
        exchange_framed_retry(socket, stream, &payload, retryable, reply_buf)?;
        if !keep_alive {
            *stream = None;
        }
        if stdout
            .write_all(reply_buf)
            .and_then(|()| stdout.write_all(b"\n"))
            .is_err()
        {
            return Err(Error::closed());
        }
        return Ok(());
    }
    let items = std::mem::take(pending);
    let retryable = !items.iter().any(|item| item.op.is_write());
    let mut batch_req = Request::new(Op::Batch);
    batch_req.keep_alive = if keep_alive { Some(true) } else { None };
    batch_req.requests = Some(items);
    let payload =
        serde_json::to_vec(&batch_req).map_err(|_| Error::new("cannot encode batch request"))?;
    if payload.len() > MAX_REQUEST_BYTES {
        return Err(Error::new("request exceeds the protocol size limit"));
    }
    exchange_framed_retry(socket, stream, &payload, retryable, reply_buf)?;
    if !keep_alive {
        *stream = None;
    }
    let envelope: BatchReplyEnvelope = serde_json::from_slice(reply_buf)
        .map_err(|_| Error::new("server returned an invalid batch reply"))?;
    if envelope.version != PROTOCOL_VERSION {
        return Err(Error::new("server protocol version mismatch"));
    }
    if !envelope.ok {
        return Err(Error::new(
            envelope
                .error
                .unwrap_or_else(|| "server rejected the batch request".to_owned()),
        ));
    }
    let results = envelope
        .results
        .ok_or_else(|| Error::new("server batch reply missing results"))?;
    for item in results {
        if serde_json::to_writer(&mut *stdout, &item).is_err() || stdout.write_all(b"\n").is_err() {
            return Err(Error::closed());
        }
    }
    Ok(())
}

fn exchange_framed_retry(
    socket: &Path,
    stream: &mut Option<FramedStream>,
    payload: &[u8],
    retryable: bool,
    reply_buf: &mut Vec<u8>,
) -> Result<()> {
    let reused = stream.is_some();
    let conn = match stream {
        Some(conn) => conn,
        None => {
            *stream = Some(connect_validated(socket)?);
            stream.as_mut().unwrap()
        }
    };
    let deadline = Instant::now() + IO_TIMEOUT;
    let first_try = conn.write_frame(payload, deadline).and_then(|()| {
        if conn.read_frame_into(MAX_REPLY_BYTES, deadline, false, reply_buf)? {
            Ok(())
        } else {
            Err(Error::new("connection closed before the reply completed"))
        }
    });
    match first_try {
        Ok(()) => Ok(()),
        Err(error) => {
            *stream = None;
            // Only retry read-only requests on a previously reused keep-alive
            // socket; non-idempotent writes are never silently re-sent.
            if !reused || !retryable {
                return Err(error);
            }
            let mut fresh = connect_validated(socket)?;
            let retry_deadline = Instant::now() + IO_TIMEOUT;
            fresh.write_frame(payload, retry_deadline)?;
            if !fresh.read_frame_into(MAX_REPLY_BYTES, retry_deadline, false, reply_buf)? {
                return Err(Error::new("connection closed before the reply completed"));
            }
            *stream = Some(fresh);
            Ok(())
        }
    }
}

fn expect_no_arguments(arguments: &[String], command: &str) -> Result<()> {
    if arguments.is_empty() {
        Ok(())
    } else {
        Err(Error::usage(format!("{command} takes no arguments")))
    }
}

// Validate the endpoint before reading stdin or the bearer token so untrusted
// or missing endpoints fail immediately without opening a socket connection.
fn validate_endpoint(project: &Project) -> Result<PathBuf> {
    let paths = ipc_paths(&project.project)?;
    check_socket_path(&paths.socket)?;
    validate_socket_path(&paths.socket)?;
    Ok(paths.socket)
}

// Re-validate and connect right before exchanging a framed request.
fn connect_validated(socket: &Path) -> Result<FramedStream> {
    validate_socket_path(socket)?;
    let stream = UnixStream::connect(socket).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => {
            Error::new("project-comms server is not running; start `project-comms serve`")
        }
        _ => Error::new("cannot connect to the project-comms server"),
    })?;
    let address = stream
        .peer_addr()
        .map_err(|_| Error::new("cannot inspect the connected IPC socket"))?;
    if address.as_pathname() != Some(socket) {
        return Err(Error::new(
            "IPC socket changed during connect; refusing to use it",
        ));
    }
    FramedStream::new(stream)
}

fn exchange(stream: &mut FramedStream, request: &Request) -> Result<Response> {
    let deadline = Instant::now() + IO_TIMEOUT;
    let payload = serde_json::to_vec(request).map_err(|_| Error::new("cannot encode request"))?;
    if payload.len() > MAX_REQUEST_BYTES {
        return Err(Error::new("request exceeds the protocol size limit"));
    }
    stream.write_frame(&payload, deadline)?;
    let mut reply = Vec::new();
    if !stream.read_frame_into(MAX_REPLY_BYTES, deadline, false, &mut reply)? {
        return Err(Error::new("connection closed before the reply completed"));
    }
    let response: Response = serde_json::from_slice(&reply)
        .map_err(|_| Error::new("server returned an invalid reply"))?;
    if response.version != PROTOCOL_VERSION {
        return Err(Error::new("server protocol version mismatch"));
    }
    if !response.ok {
        return Err(Error::new(
            response
                .error
                .unwrap_or_else(|| "server rejected the request".to_owned()),
        ));
    }
    Ok(response)
}

fn check_socket_path(path: &Path) -> Result<()> {
    if path.as_os_str().as_bytes().len() > MAX_SOCKET_PATH_BYTES {
        return Err(Error::new(
            "state directory path is too long for a Unix socket",
        ));
    }
    Ok(())
}

// Client-side endpoint validation before the capability is read or sent. Every
// parent component must be a real directory owned by this user or root and not
// writable by another user (a root-owned sticky directory such as /tmp is
// allowed), and the state directory itself must be private to this user.
fn validate_socket_path(path: &Path) -> Result<()> {
    let directory = path
        .parent()
        .ok_or_else(|| Error::new("IPC socket has no parent directory"))?;
    validate_parent_chain(directory)?;
    let uid = geteuid().as_raw();
    let directory_metadata = fs::symlink_metadata(directory)
        .map_err(|_| Error::new("cannot inspect the state directory"))?;
    assert_private_directory(&directory_metadata, uid, "state directory")?;

    let metadata = fs::symlink_metadata(path).map_err(|error| match error.kind() {
        io::ErrorKind::NotFound => {
            Error::new("project-comms server is not running; start `project-comms serve`")
        }
        _ => Error::new("cannot inspect the IPC socket"),
    })?;
    if metadata.file_type().is_symlink() {
        return Err(Error::new(
            "IPC socket path is a symbolic link; refusing to connect",
        ));
    }
    if !metadata.file_type().is_socket() {
        return Err(Error::new(
            "IPC socket path is not a socket; refusing to connect",
        ));
    }
    if metadata.uid() != uid {
        return Err(Error::new(
            "IPC socket is owned by another user; refusing to connect",
        ));
    }
    let mode = metadata.mode() & 0o777;
    if mode != 0o600 {
        return Err(Error::new(
            "IPC socket permissions are not 0600; refusing to connect",
        ));
    }
    Ok(())
}

fn validate_parent_chain(directory: &Path) -> Result<()> {
    validate_directory_chain(directory, false)
}

// Used before any state write: walk from the root and validate every component
// that exists. The first missing component ends the walk, because nothing below
// it can exist yet; its deepest existing parent is the trust boundary for the
// directories that are about to be created.
fn validate_existing_ancestor_chain(directory: &Path) -> Result<()> {
    validate_directory_chain(directory, true)
}

fn validate_directory_chain(directory: &Path, allow_missing_tail: bool) -> Result<()> {
    if !directory.is_absolute() {
        return Err(Error::new("state directory path must be absolute"));
    }
    let uid = geteuid().as_raw();
    let mut current = PathBuf::new();
    for component in directory.components() {
        match component {
            Component::RootDir => current.push("/"),
            Component::Normal(name) => current.push(name),
            _ => {
                return Err(Error::new(
                    "state directory path must not contain '.' or '..'",
                ));
            }
        }
        let metadata = match fs::symlink_metadata(&current) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound && allow_missing_tail => {
                return Ok(());
            }
            Err(_) => return Err(Error::new("cannot inspect the state directory path")),
        };
        // A dangling symlink is still reported by lstat as a symlink, so this
        // rejects it even though its target is missing.
        if metadata.file_type().is_symlink() {
            return Err(Error::new(
                "state directory path contains a symbolic link; refusing to use it",
            ));
        }
        if !metadata.is_dir() {
            return Err(Error::new(
                "state directory path contains a non-directory; refusing to use it",
            ));
        }
        let owner = metadata.uid();
        if owner != 0 && owner != uid {
            return Err(Error::new(
                "state directory path is owned by another user; refusing to use it",
            ));
        }
        let mode = metadata.mode() & 0o777;
        let sticky = metadata.mode() & 0o1000 != 0;
        if mode & 0o022 != 0 && !(sticky && owner == 0) {
            return Err(Error::new(
                "state directory path is writable by another user; refusing to use it",
            ));
        }
    }
    Ok(())
}

fn read_token() -> Result<String> {
    let Some(path) = std::env::var_os("PROJECT_COMMS_TOKEN_FILE").filter(|value| !value.is_empty())
    else {
        return Err(Error::new("PROJECT_COMMS_TOKEN_FILE is not set"));
    };
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC).bits() as i32)
        .open(&path)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                Error::new("token file not found")
            } else {
                Error::new("cannot open token file")
            }
        })?;
    let metadata = file
        .metadata()
        .map_err(|_| Error::new("cannot inspect token file"))?;
    assert_private_regular(&metadata, geteuid().as_raw(), "token file")?;
    if metadata.len() > MAX_TOKEN_FILE_BYTES {
        return Err(Error::new("token file is too large"));
    }
    let mut contents = Vec::new();
    (&file)
        .take(MAX_TOKEN_FILE_BYTES + 1)
        .read_to_end(&mut contents)
        .map_err(|_| Error::new("cannot read token file"))?;
    if contents.len() as u64 > MAX_TOKEN_FILE_BYTES {
        return Err(Error::new("token file is too large"));
    }
    let text =
        std::str::from_utf8(&contents).map_err(|_| Error::new("token file is not valid UTF-8"))?;
    let token = text.trim_end_matches(['\r', '\n']);
    if token.is_empty() || token.bytes().any(|byte| byte.is_ascii_whitespace()) {
        return Err(Error::new("token file must contain exactly one capability"));
    }
    Ok(token.to_owned())
}

fn read_stdin_text() -> Result<String> {
    let mut text = Vec::new();
    io::stdin()
        .lock()
        .take(store::MAX_TEXT_BYTES as u64 + 1)
        .read_to_end(&mut text)
        .map_err(|_| Error::new("cannot read message text from stdin"))?;
    if text.len() > store::MAX_TEXT_BYTES {
        return Err(Error::new("message text exceeds the size limit"));
    }
    String::from_utf8(text).map_err(|_| Error::new("message text must be valid UTF-8"))
}

fn emit_json(value: &impl Serialize) -> Result<()> {
    let line = serde_json::to_string(value).map_err(|_| Error::new("cannot encode JSON output"))?;
    emit_line(&line)
}

fn emit_line(line: &str) -> Result<()> {
    let mut stdout = io::stdout().lock();
    match writeln!(stdout, "{line}").and_then(|()| stdout.flush()) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Err(Error::closed()),
        Err(_) => Err(Error::new("cannot write output")),
    }
}

// Absolute deadline: remaining time is verified before every syscall, and
// kernel socket timeouts are re-armed whenever elapsed time exceeds the slack.
fn remaining_deadline(deadline: Instant) -> Result<Duration> {
    let now = Instant::now();
    if now >= deadline {
        return Err(Error::new("connection timed out"));
    }
    let remaining = deadline - now;
    // Keep the kernel timeout non-zero: a sub-millisecond remainder can round
    // down to a zero timeval, which means "no timeout" on Unix.
    if remaining < Duration::from_millis(1) {
        return Err(Error::new("connection timed out"));
    }
    Ok(remaining)
}

fn assert_private_directory(metadata: &fs::Metadata, uid: u32, label: &str) -> Result<()> {
    if metadata.file_type().is_symlink() {
        return Err(Error::new(format!("{label} is a symbolic link")));
    }
    if !metadata.is_dir() {
        return Err(Error::new(format!("{label} is not a directory")));
    }
    if metadata.uid() != uid {
        return Err(Error::new(format!("{label} is owned by another user")));
    }
    let mode = metadata.mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(Error::new(format!(
            "{label} permissions are too open (0{mode:03o})"
        )));
    }
    Ok(())
}

fn assert_private_regular(metadata: &fs::Metadata, uid: u32, label: &str) -> Result<()> {
    if !metadata.is_file() {
        return Err(Error::new(format!("{label} is not a regular file")));
    }
    if metadata.uid() != uid {
        return Err(Error::new(format!("{label} is owned by another user")));
    }
    if metadata.nlink() != 1 {
        return Err(Error::new(format!(
            "{label} has multiple hard links; refusing to use it"
        )));
    }
    let mode = metadata.mode() & 0o777;
    if mode & 0o077 != 0 {
        return Err(Error::new(format!(
            "{label} permissions are too open (0{mode:03o})"
        )));
    }
    Ok(())
}
