//! Cold snapshot for JSON/files; SQLite uses its online backup API, including WAL.
use rusqlite::{Connection, OpenFlags, backup::Backup};
use serde_json::json;
use std::{
    fs, io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::Duration,
};

pub(crate) const MARKER: &str = ".ai-chat-rust-snapshot-v1";
const FILES: &[&str] = &[
    "config/config/ai-chat.yaml",
    "config/default_config/ai-chat.yaml",
    "config/billing.json",
    "config/daily-summary.json",
    "config/summary-state.json",
    "config/heartflow-state.json",
    "config/knowledge.json",
    "config/scheduler-tasks.json",
    "config/self-evaluation.json",
    "config/topics.json",
    "config/voice_sample.mp3",
];
const DIRS: &[&str] = &["config/profiles", "data/avatars", "resources/face"];
const DBS: &[&str] = &["config/memory.db", "config/image-cache.db"];

pub(crate) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn sqlite_error(err: rusqlite::Error) -> io::Error {
    io::Error::other(err)
}

fn kind(root: &Path, relative: &Path) -> io::Result<Option<fs::FileType>> {
    let mut current = root.to_owned();
    let mut last = None;
    for part in relative.components() {
        current.push(part);
        let meta = match fs::symlink_metadata(&current) {
            Ok(meta) => meta,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        };
        if meta.is_symlink() {
            return Err(invalid(
                "snapshot input contains a symlink; use a real local copy",
            ));
        }
        last = Some(meta.file_type());
    }
    Ok(last)
}

fn copy_entry(root: &Path, relative: &Path, dest: &Path, depth: u8) -> io::Result<usize> {
    let Some(kind) = kind(root, relative)? else {
        return Ok(0);
    };
    if depth == 0 {
        return Err(invalid("snapshot data nesting is too deep"));
    }
    let src = root.join(relative);
    let dst = dest.join(relative);
    if kind.is_dir() {
        fs::create_dir_all(&dst)?;
        let mut count = 0;
        for child in fs::read_dir(src)? {
            count += copy_entry(root, &relative.join(child?.file_name()), dest, depth - 1)?;
        }
        return Ok(count);
    }
    if !kind.is_file() {
        return Err(invalid("snapshot input is not a regular file"));
    }
    private_copy(&src, &dst)?;
    Ok(1)
}

fn private_copy(src: &Path, dst: &Path) -> io::Result<()> {
    fs::create_dir_all(
        dst.parent()
            .ok_or_else(|| invalid("invalid snapshot destination"))?,
    )?;
    let mut to = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(dst)?;
    io::copy(&mut fs::File::open(src)?, &mut to)?;
    to.sync_all()
}

fn database(root: &Path, relative: &Path, dest: &Path) -> io::Result<bool> {
    let Some(kind) = kind(root, relative)? else {
        return Ok(false);
    };
    if !kind.is_file() {
        return Err(invalid("snapshot database is not a regular file"));
    }
    // SQLite loads sidecars by name, so reject linked or special sidecars too.
    for suffix in ["-wal", "-shm", "-journal"] {
        let path = PathBuf::from(format!("{}{suffix}", relative.display()));
        if kind_of_special(root, &path)? {
            return Err(invalid("invalid SQLite sidecar"));
        }
    }
    let dst = dest.join(relative);
    fs::create_dir_all(dst.parent().unwrap())?;
    fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&dst)?;
    let src = Connection::open_with_flags(
        root.join(relative),
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )
    .map_err(sqlite_error)?;
    src.busy_timeout(Duration::from_secs(2))
        .map_err(sqlite_error)?;
    let mut output = Connection::open(&dst).map_err(sqlite_error)?;
    let handle = Backup::new(&src, &mut output).map_err(sqlite_error)?;
    let start = std::time::Instant::now();
    loop {
        use rusqlite::backup::StepResult::*;
        match handle.step(128).map_err(sqlite_error)? {
            Done => break,
            Busy | Locked => std::thread::sleep(Duration::from_millis(20)),
            _ => {}
        }
        if start.elapsed() > Duration::from_secs(120) {
            return Err(invalid("SQLite snapshot did not finish in time"));
        }
    }
    drop(handle);
    let check: String = output
        .query_row("PRAGMA quick_check(1)", [], |row| row.get(0))
        .map_err(sqlite_error)?;
    if check != "ok" {
        return Err(invalid("SQLite integrity check failed"));
    }
    Ok(true)
}

fn kind_of_special(root: &Path, path: &Path) -> io::Result<bool> {
    Ok(kind(root, path)?.is_some_and(|file| !file.is_file()))
}

pub struct SnapshotReport {
    pub files: usize,
    pub databases: usize,
}

/// The source is never opened for data writes. Stop the legacy plugin (and use a
/// private filesystem) for a consistent cut across SQLite and other files.
/// Separate source/destination trees are required; a finished snapshot is never
/// overwritten, and an interrupted migration has no ready marker.
pub fn take(
    source: &Path,
    destination: &Path,
    bot: u64,
    custom_billing: Option<&Path>,
    custom_voice: Option<&Path>,
) -> io::Result<SnapshotReport> {
    if bot == 0 {
        return Err(invalid("bot ID must be nonzero"));
    }
    let source = source.canonicalize()?;
    if !source.is_dir() || !source.join("config").is_dir() {
        return Err(invalid(
            "source must be the legacy ai-chat-plugin directory",
        ));
    }
    let parent = destination
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()?;
    let dest = parent.join(
        destination
            .file_name()
            .ok_or_else(|| invalid("invalid snapshot destination"))?,
    );
    if dest.starts_with(&source) {
        return Err(invalid("snapshot destination must be outside the source"));
    }
    fs::DirBuilder::new().mode(0o700).create(&dest)?;
    let result = (|| {
        let mut report = SnapshotReport {
            files: 0,
            databases: 0,
        };
        for rel in FILES {
            report.files += copy_entry(&source, Path::new(rel), &dest, 1)?;
        }
        for rel in DIRS {
            report.files += copy_entry(&source, Path::new(rel), &dest, 8)?;
        }
        let memory = database(&source, Path::new(DBS[0]), &dest)?;
        let images = database(&source, Path::new(DBS[1]), &dest)?;
        report.databases = usize::from(memory) + usize::from(images);
        for (custom, path) in [
            (custom_billing, "custom-state/billing.json"),
            (custom_voice, "custom-state/voice_sample.mp3"),
        ] {
            if let Some(file) = custom {
                if !fs::symlink_metadata(file)?.is_file() {
                    return Err(invalid("custom state must be a regular file"));
                }
                private_copy(file, &dest.join(path))?;
                report.files += 1;
            }
        }
        let mut marker = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(dest.join(MARKER))?;
        use io::Write;
        writeln!(
            marker,
            "{}",
            json!({"version":1,"bot":bot.to_string(),"memory":memory})
        )?;
        marker.sync_all()?;
        Ok(report)
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&dest);
    }
    result
}
