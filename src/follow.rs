// Wake hints for a follower of the private SQLite store.
//
// SQLite remains the source of truth: a hint only shortens the wait before the
// next drain, and every wake is followed by a cursor query. On Linux a
// directory watch on the exact database and WAL names supplies the hint; any
// watcher setup or runtime failure falls back to the same 100 ms polling the
// CLI already uses. Non-Linux targets always poll.

#[cfg(target_os = "linux")]
use std::ffi::{OsStr, OsString};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;
#[cfg(target_os = "linux")]
use std::time::Instant;

use crate::store::{Error, Result};

const POLL_INTERVAL: Duration = Duration::from_millis(100);
#[cfg(target_os = "linux")]
// Leave room for scheduling and the replay query within the two-second target.
const MAX_WAIT: Duration = Duration::from_millis(1900);
#[cfg(target_os = "linux")]
const FLOOD_PAUSE: Duration = Duration::from_millis(10);

#[derive(Clone, Copy, PartialEq, Eq)]
struct Identity {
    device: u64,
    inode: u64,
}

struct Guard {
    directory: PathBuf,
    database: PathBuf,
    directory_identity: Identity,
    database_identity: Identity,
    #[cfg(target_os = "linux")]
    database_name: OsString,
    #[cfg(target_os = "linux")]
    wal_name: OsString,
}

#[cfg(target_os = "linux")]
enum Backend {
    Watch(Watch),
    Polling,
}

#[cfg(target_os = "linux")]
struct Watch {
    inotify: rustix::fd::OwnedFd,
}

pub(crate) struct Follow {
    guard: Guard,
    #[cfg(target_os = "linux")]
    backend: Backend,
}

impl Follow {
    pub(crate) fn new(database_path: &Path) -> Result<Self> {
        let directory = match database_path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent,
            _ => return Err(Error::new("state database path has no directory")),
        };
        #[cfg(target_os = "linux")]
        let name = database_path
            .file_name()
            .ok_or_else(|| Error::new("state database path has no file name"))?;
        let directory_identity = identity(directory, true, "state directory")?;
        let database_identity = identity(database_path, false, "state database")?;
        let guard = Guard {
            directory: directory.to_path_buf(),
            database: database_path.to_path_buf(),
            directory_identity,
            database_identity,
            #[cfg(target_os = "linux")]
            database_name: name.to_owned(),
            #[cfg(target_os = "linux")]
            wal_name: sidecar(name, "-wal"),
        };
        Ok(Self {
            #[cfg(target_os = "linux")]
            backend: setup(&guard.directory),
            guard,
        })
    }

    /// Block until a relevant change, a lost watcher, or the catch-up deadline.
    /// Returning `Ok` always means the caller should drain by cursor; it never
    /// means a message is present. The main-file identity is verified before
    /// every return, including the 100 ms polling fallback.
    pub(crate) fn wait(&mut self) -> Result<()> {
        #[cfg(target_os = "linux")]
        match self.wait_linux()? {
            Some(Wake::Hint) => {}
            Some(Wake::LostWatcher) => {
                // A lost watch is only survivable if the database is the same
                // object; a replaced or missing one stays fatal.
                self.guard.check()?;
                self.backend = Backend::Polling;
                warn(
                    "lost the state directory watch while the database was unchanged; \
                     falling back to 100ms polling",
                );
                return Ok(());
            }
            None => std::thread::sleep(POLL_INTERVAL),
        }
        #[cfg(not(target_os = "linux"))]
        std::thread::sleep(POLL_INTERVAL);
        self.guard.check()?;
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn wait_linux(&mut self) -> Result<Option<Wake>> {
        match &mut self.backend {
            Backend::Watch(watch) => Ok(Some(wait_watch(&self.guard, watch)?)),
            Backend::Polling => Ok(None),
        }
    }

    /// Fail if the state directory or main database was replaced or removed.
    /// WAL replacement is normal and is not checked here.
    pub(crate) fn check(&self) -> Result<()> {
        self.guard.check()
    }
}

impl Guard {
    fn check(&self) -> Result<()> {
        if identity(&self.directory, true, "state directory")? != self.directory_identity {
            return Err(Error::new(
                "state directory was replaced; stop following the old database",
            ));
        }
        if identity(&self.database, false, "state database")? != self.database_identity {
            return Err(Error::new(
                "state database was replaced; stop following the old database",
            ));
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn is_relevant(&self, name: &OsStr) -> bool {
        name == self.database_name.as_os_str() || name == self.wal_name.as_os_str()
    }
}

fn identity(path: &Path, directory: bool, label: &str) -> Result<Identity> {
    let metadata = fs::symlink_metadata(path)
        .map_err(|error| Error::new(format!("cannot inspect {label}: {error}")))?;
    if metadata.file_type().is_symlink() {
        return Err(Error::new(format!(
            "{label} is a symbolic link; refusing to follow it"
        )));
    }
    let kind_matches = if directory {
        metadata.is_dir()
    } else {
        metadata.is_file()
    };
    if !kind_matches {
        let expected = if directory {
            "directory"
        } else {
            "regular file"
        };
        return Err(Error::new(format!(
            "{label} is not a {expected}; refusing to follow it"
        )));
    }
    Ok(Identity {
        device: metadata.dev(),
        inode: metadata.ino(),
    })
}

#[cfg(target_os = "linux")]
fn sidecar(name: &OsStr, suffix: &str) -> OsString {
    let mut value = name.to_owned();
    value.push(suffix);
    value
}

#[cfg(target_os = "linux")]
fn setup(directory: &Path) -> Backend {
    use rustix::fs::inotify::{self, CreateFlags, WatchFlags};

    let watched = inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK).and_then(|fd| {
        inotify::add_watch(
            &fd,
            directory,
            WatchFlags::MODIFY
                | WatchFlags::CLOSE_WRITE
                | WatchFlags::CREATE
                | WatchFlags::DELETE
                | WatchFlags::MOVED_TO
                | WatchFlags::MOVED_FROM
                | WatchFlags::DELETE_SELF
                | WatchFlags::MOVE_SELF
                | WatchFlags::ONLYDIR
                | WatchFlags::DONT_FOLLOW,
        )?;
        Ok(fd)
    });
    match watched {
        Ok(inotify) => Backend::Watch(Watch { inotify }),
        Err(error) => {
            warn(&format!(
                "cannot watch the state directory; falling back to 100ms polling: {error}"
            ));
            Backend::Polling
        }
    }
}

#[cfg(target_os = "linux")]
enum Wake {
    Hint,
    LostWatcher,
}

#[cfg(target_os = "linux")]
enum Reaction {
    Hint,
    Overflow,
    Ignore,
    LostWatcher,
}

#[cfg(target_os = "linux")]
fn reaction(event: &rustix::fs::inotify::Event<'_>, guard: &Guard) -> Reaction {
    use rustix::fs::inotify::ReadFlags;
    use std::os::unix::ffi::OsStrExt;

    let flags = event.events();
    if flags.contains(ReadFlags::QUEUE_OVERFLOW) {
        return Reaction::Overflow;
    }
    if flags.intersects(ReadFlags::IGNORED | ReadFlags::UNMOUNT) {
        return Reaction::LostWatcher;
    }
    if flags.intersects(ReadFlags::DELETE_SELF | ReadFlags::MOVE_SELF) {
        return Reaction::LostWatcher;
    }
    let Some(name) = event.file_name() else {
        return Reaction::Ignore;
    };
    let name = OsStr::from_bytes(name.to_bytes());
    if guard.is_relevant(name) {
        Reaction::Hint
    } else {
        // SHM, journal, and unrelated files in the state directory never wake
        // the follower; the exact main and WAL names are the whole contract.
        Reaction::Ignore
    }
}

#[cfg(target_os = "linux")]
fn wait_watch(guard: &Guard, watch: &mut Watch) -> Result<Wake> {
    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use rustix::fs::inotify;
    use rustix::io::Errno;
    use std::mem::MaybeUninit;

    let deadline = Instant::now() + MAX_WAIT;
    let mut buffer = [MaybeUninit::<u8>::uninit(); 8192];
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            // Catch-up tick: drain even without a hint.
            return Ok(Wake::Hint);
        }
        let timeout = Timespec::try_from(remaining)
            .map_err(|_| Error::new("state watch wait duration is out of range"))?;
        let ready = {
            let mut fds = [PollFd::new(&watch.inotify, PollFlags::IN)];
            match poll(&mut fds, Some(&timeout)) {
                Ok(0) => return Ok(Wake::Hint),
                Ok(_) => fds[0].revents(),
                Err(Errno::INTR) => continue,
                // Any other poll failure makes the watch unusable; identity is
                // checked by the caller before falling back to polling.
                Err(_) => return Ok(Wake::LostWatcher),
            }
        };
        if ready.intersects(PollFlags::ERR | PollFlags::HUP | PollFlags::NVAL) {
            return Ok(Wake::LostWatcher);
        }
        if !ready.contains(PollFlags::IN) {
            continue;
        }

        // Parse exactly one complete kernel buffer. Stopping at an arbitrary
        // event count or at the first relevant event would discard hints that
        // are already in the buffer consumed by this read.
        let mut seen = 0usize;
        let mut hint = false;
        let mut overflow = false;
        let mut lost = false;
        {
            let mut reader = inotify::Reader::new(&watch.inotify, &mut buffer);
            loop {
                match reader.next() {
                    Ok(event) => {
                        seen += 1;
                        match reaction(&event, guard) {
                            Reaction::Hint => hint = true,
                            Reaction::Overflow => overflow = true,
                            Reaction::LostWatcher => lost = true,
                            Reaction::Ignore => {}
                        }
                    }
                    Err(Errno::AGAIN) | Err(Errno::INTR) => break,
                    Err(_) => {
                        // The watch itself is unusable; identity is checked by
                        // the caller before degrading to polling.
                        lost = true;
                        break;
                    }
                }
                if reader.is_buffer_empty() {
                    break;
                }
            }
        }
        if lost {
            return Ok(Wake::LostWatcher);
        }
        if hint || overflow {
            return Ok(Wake::Hint);
        }
        if seen > 0 {
            // Only irrelevant sidecar events arrived; throttle sustained churn
            // without delaying normal relevant traffic, which returns above.
            let pause = FLOOD_PAUSE.min(deadline.saturating_duration_since(Instant::now()));
            if !pause.is_zero() {
                std::thread::sleep(pause);
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn warn(message: &str) {
    use std::io::Write as _;

    let _ = writeln!(std::io::stderr().lock(), "project-comms: {message}");
}

#[cfg(test)]
mod tests {
    use super::Follow;
    use std::fs;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn scratch(name: &str) -> std::path::PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|value| value.as_nanos())
            .unwrap_or_default();
        let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
        let root = std::env::temp_dir().join(format!(
            "project-comms-follow-{name}-{}-{nonce}-{unique}",
            std::process::id()
        ));
        fs::create_dir_all(&root).expect("create scratch directory");
        root
    }

    fn follow(database: &std::path::Path) -> Follow {
        // store::Error has no Debug in the crate, so report its message here.
        Follow::new(database).unwrap_or_else(|error| panic!("construct follow: {}", error.message))
    }

    fn require_check(follow: &Follow) {
        if let Err(error) = follow.check() {
            panic!("unchanged database is accepted: {}", error.message);
        }
    }

    #[test]
    fn replaced_database_is_fatal() {
        let root = scratch("replaced");
        let database = root.join("comms-v1.db");
        fs::write(&database, b"original").expect("write database");
        let follow = follow(&database);
        require_check(&follow);

        let replacement = root.join("replacement");
        fs::write(&replacement, b"replacement").expect("write replacement");
        fs::rename(&replacement, &database).expect("replace database");
        assert!(follow.check().is_err());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn missing_directory_is_fatal() {
        let root = scratch("missing");
        let database = root.join("comms-v1.db");
        fs::write(&database, b"original").expect("write database");
        let follow = follow(&database);
        fs::remove_dir_all(&root).expect("remove directory");
        assert!(follow.check().is_err());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn wal_replacement_wakes_before_catch_up() {
        use std::time::Instant;

        let root = scratch("wake");
        let database = root.join("mail.db");
        let wal = root.join("mail.db-wal");
        let replacement = root.join("replacement");
        fs::write(&database, b"original").expect("write database");
        fs::write(&wal, b"original wal").expect("write existing WAL");
        fs::write(&replacement, b"new wal").expect("write replacement WAL");
        let mut follower = follow(&database);
        // Polling would return after 100 ms; the backend must really be inotify.
        assert!(matches!(&follower.backend, super::Backend::Watch(_)));

        let writer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(150));
            fs::rename(replacement, wal)
        });
        let started = Instant::now();
        if let Err(error) = follower.wait() {
            panic!("wait: {}", error.message);
        }
        let elapsed = started.elapsed();
        writer.join().expect("writer thread").expect("replace WAL");
        assert!(
            elapsed >= std::time::Duration::from_millis(120),
            "wait returned before WAL replacement, as polling would: {elapsed:?}"
        );
        assert!(
            elapsed < std::time::Duration::from_millis(1500),
            "wait only returned at catch-up: {elapsed:?}"
        );
        require_check(&follower);
        let _ = fs::remove_dir_all(&root);
    }
}
