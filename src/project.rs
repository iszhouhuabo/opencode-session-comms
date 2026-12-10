// Project discovery: one Git project is one canonical common directory.

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::store::{Error, Result};

const SESSION_VARIABLE: &str = "PROJECT_COMMS_SESSION";
const TOKEN_FILE_VARIABLE: &str = "PROJECT_COMMS_TOKEN_FILE";
const MAX_GIT_META_BYTES: u64 = 8192;

pub(crate) struct Project {
    pub(crate) project: String,
    pub(crate) worktree: String,
}

pub(crate) fn resolve() -> Result<Project> {
    if let Ok(cwd) = std::env::current_dir()
        && let Ok(project) = resolve_pure_rust_from(&cwd)
    {
        return Ok(project);
    }
    resolve_via_git_in(None)
}

fn resolve_pure_rust_from(cwd: &Path) -> Result<Project> {
    let mut current = Some(cwd);
    let mut found = None;
    while let Some(dir) = current {
        let candidate = dir.join(".git");
        match fs::symlink_metadata(&candidate) {
            Ok(meta) => {
                if cwd.starts_with(&candidate) || meta.file_type().is_symlink() {
                    return Err(Error::new("fallback to git"));
                }
                found = Some((dir, candidate, meta));
                break;
            }
            Err(_) => current = dir.parent(),
        }
    }

    let (parent_dir, dot_git, meta) =
        found.ok_or_else(|| Error::new("not inside a Git working tree"))?;

    let git_dir = if meta.is_dir() {
        let head = dot_git.join("HEAD");
        let objects = dot_git.join("objects");
        let commondir = dot_git.join("commondir");
        if !head.is_file() || (!objects.is_dir() && !commondir.is_file()) {
            return Err(Error::new("invalid git directory"));
        }
        dot_git
    } else if meta.is_file() {
        let content = read_bounded(&dot_git)?;
        let line = content
            .lines()
            .next()
            .unwrap_or_default()
            .trim_end_matches('\r');
        let raw = line
            .strip_prefix("gitdir: ")
            .ok_or_else(|| Error::new("invalid .git file format"))?;
        if raw.is_empty() {
            return Err(Error::new("empty gitdir"));
        }
        let target = parent_dir.join(raw);
        if !target.join("HEAD").is_file() {
            return Err(Error::new("invalid gitdir target"));
        }
        target
    } else {
        return Err(Error::new("unsupported .git entry"));
    };

    let commondir_file = git_dir.join("commondir");
    let project_path = if commondir_file.is_file() {
        let raw = read_bounded(&commondir_file)?;
        let rel = raw.trim_end_matches(['\r', '\n']);
        if rel.is_empty() {
            return Err(Error::new("empty commondir"));
        }
        git_dir.join(rel)
    } else {
        git_dir
    };

    Ok(Project {
        project: canonical_path(&project_path)?,
        worktree: canonical_path(parent_dir)?,
    })
}

fn read_bounded(path: &Path) -> Result<String> {
    let file = File::open(path).map_err(|_| Error::new("cannot read git metadata"))?;
    let meta = file
        .metadata()
        .map_err(|_| Error::new("cannot inspect git metadata"))?;
    if !meta.is_file() || meta.len() > MAX_GIT_META_BYTES {
        return Err(Error::new("invalid git metadata file"));
    }
    let mut bytes = Vec::new();
    file.take(MAX_GIT_META_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Error::new("cannot read git metadata"))?;
    if bytes.len() as u64 > MAX_GIT_META_BYTES {
        return Err(Error::new("git metadata file too large"));
    }
    String::from_utf8(bytes).map_err(|_| Error::new("git metadata is not valid UTF-8"))
}

fn resolve_via_git_in(cwd: Option<&Path>) -> Result<Project> {
    let mut git = Command::new("git");
    if let Some(dir) = cwd {
        git.current_dir(dir);
    }
    git.args([
        "rev-parse",
        "--path-format=absolute",
        "--show-toplevel",
        "--git-common-dir",
    ]);
    // Discovery starts at the current directory only: inherited Git overrides
    // and session/token variables never reach the subprocess.
    git.env_clear();
    for (key, value) in std::env::vars_os() {
        if !is_private(&key) {
            git.env(key, value);
        }
    }
    git.env("GIT_TERMINAL_PROMPT", "0");
    git.env("GIT_OPTIONAL_LOCKS", "0");

    let output = git
        .output()
        .map_err(|error| Error::new(format!("cannot run git: {error}")))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr
            .lines()
            .next()
            .unwrap_or_default()
            .chars()
            .take(300)
            .collect::<String>();
        return Err(Error::new(if detail.is_empty() {
            "not inside a Git working tree".to_owned()
        } else {
            format!("not inside a Git working tree: {detail}")
        }));
    }

    // Paths must be valid UTF-8: replacing bytes would let two different Git
    // projects collapse onto one name. Records are split exactly on '\n' so a
    // trailing CR or an extra blank record is rejected, not normalized away.
    let stdout = std::str::from_utf8(&output.stdout).map_err(|_| unexpected_output())?;
    let stdout = stdout.strip_suffix('\n').unwrap_or(stdout);
    let mut records = stdout.split('\n');
    let (Some(worktree), Some(common_dir), None) = (records.next(), records.next(), records.next())
    else {
        return Err(unexpected_output());
    };
    if worktree.is_empty() || common_dir.is_empty() {
        return Err(unexpected_output());
    }
    Ok(Project {
        project: canonical_path(Path::new(common_dir))?,
        worktree: canonical_path(Path::new(worktree))?,
    })
}

fn unexpected_output() -> Error {
    Error::new("unexpected git rev-parse output; cannot resolve project")
}

fn is_private(key: &OsStr) -> bool {
    let key = key.as_bytes();
    key == SESSION_VARIABLE.as_bytes()
        || key == TOKEN_FILE_VARIABLE.as_bytes()
        || key.starts_with(b"GIT_")
}

fn canonical_path(path: &Path) -> Result<String> {
    let resolved: PathBuf =
        fs::canonicalize(path).map_err(|_| Error::new("cannot resolve project paths"))?;
    resolved
        .into_os_string()
        .into_string()
        .map_err(|_| Error::new("cannot resolve project paths"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "project_comms_{label}_{}_{}",
            std::process::id(),
            id
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn git(dir: &Path, args: &[&str]) {
        let status = Command::new("git")
            .current_dir(dir)
            .args(args)
            .status()
            .expect("git must be installed");
        assert!(status.success(), "git {args:?} failed");
    }

    #[test]
    fn test_is_private() {
        assert!(is_private(OsStr::new("PROJECT_COMMS_SESSION")));
        assert!(is_private(OsStr::new("PROJECT_COMMS_TOKEN_FILE")));
        assert!(is_private(OsStr::new("GIT_DIR")));
        assert!(is_private(OsStr::new("GIT_WORK_TREE")));
        assert!(!is_private(OsStr::new("PATH")));
        assert!(!is_private(OsStr::new("HOME")));
    }

    #[test]
    fn test_non_git_dir() {
        let tmp = temp_dir("nongit");
        let err = resolve_pure_rust_from(&tmp);
        let _ = fs::remove_dir_all(&tmp);
        assert!(err.is_err());
    }

    #[test]
    fn test_repo_root_subdir_and_linked_worktree() {
        let tmp = temp_dir("worktree");
        let repo = tmp.join("repo");
        let subdir = repo.join("a").join("b");
        let wt = tmp.join("wt");
        let wt_sub = wt.join("nested");
        fs::create_dir_all(&repo).unwrap();

        git(&repo, &["init", "-q", "-b", "main"]);
        git(
            &repo,
            &[
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "-q",
                "--allow-empty",
                "-m",
                "init",
            ],
        );
        fs::create_dir_all(&subdir).unwrap();
        git(
            &repo,
            &["worktree", "add", "-q", "-b", "wt", wt.to_str().unwrap()],
        );
        fs::create_dir_all(&wt_sub).unwrap();

        for path in [&repo, &subdir, &wt, &wt_sub] {
            let fast = resolve_pure_rust_from(path)
                .unwrap_or_else(|e| panic!("fast failed on {path:?}: {}", e.message));
            let via_git = resolve_via_git_in(Some(path))
                .unwrap_or_else(|e| panic!("git failed on {path:?}: {}", e.message));
            assert_eq!(
                fast.project, via_git.project,
                "project mismatch for {path:?}"
            );
            assert_eq!(
                fast.worktree, via_git.worktree,
                "worktree mismatch for {path:?}"
            );
        }

        // Worktree shares canonical project with repo, distinct worktree path.
        let r = resolve_pure_rust_from(&repo)
            .unwrap_or_else(|e| panic!("repo resolve failed: {}", e.message));
        let w = resolve_pure_rust_from(&wt)
            .unwrap_or_else(|e| panic!("worktree resolve failed: {}", e.message));
        assert_eq!(r.project, w.project);
        assert_ne!(r.worktree, w.worktree);

        // Inside .git falls back cleanly instead of returning repo root.
        assert!(resolve_pure_rust_from(&repo.join(".git")).is_err());

        let _ = fs::remove_dir_all(&tmp);
    }
}
