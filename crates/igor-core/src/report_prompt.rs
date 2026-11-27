use std::{
    ffi::OsStr,
    fmt,
    fs::{self, Metadata, OpenOptions},
    io::{Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt},
    },
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
};

use serde::Serialize;
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::{Project, ProjectId, ReportConfig};

pub const REPORT_PROMPT_VERSION: u32 = 1;
pub const MAX_REPORT_PROMPT_BYTES: u64 = 1024 * 1024;
const MAX_GIT_OUTPUT_BYTES: u64 = 16 * 1024;

/// Owned bytes and provenance, independent of subsequent worktree/HEAD changes.
/// Serialization intentionally includes the text; Debug does not.
#[derive(Clone, Eq, PartialEq, Serialize)]
pub struct ReportPrompt {
    schema_version: u32,
    project_id: ProjectId,
    relative_path: PathBuf,
    git_revision: String,
    git_blob_id: String,
    sha256: String,
    text: String,
}

impl ReportPrompt {
    #[must_use]
    pub fn schema_version(&self) -> u32 {
        self.schema_version
    }
    #[must_use]
    pub fn project_id(&self) -> ProjectId {
        self.project_id
    }
    #[must_use]
    pub fn relative_path(&self) -> &Path {
        &self.relative_path
    }
    #[must_use]
    pub fn git_revision(&self) -> &str {
        &self.git_revision
    }
    #[must_use]
    pub fn git_blob_id(&self) -> &str {
        &self.git_blob_id
    }
    #[must_use]
    pub fn sha256(&self) -> &str {
        &self.sha256
    }
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }
    #[must_use]
    pub fn size_bytes(&self) -> u64 {
        self.text.len() as u64
    }
}

impl fmt::Debug for ReportPrompt {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReportPrompt")
            .field("schema_version", &self.schema_version)
            .field("project_id", &self.project_id)
            .field("relative_path", &self.relative_path)
            .field("git_revision", &self.git_revision)
            .field("git_blob_id", &self.git_blob_id)
            .field("sha256", &self.sha256)
            .field("size_bytes", &self.size_bytes())
            .finish()
    }
}

#[derive(Debug, Error)]
pub enum ReportPromptError {
    #[error("unsafe report prompt path {path:?}: {reason}")]
    UnsafePath { path: PathBuf, reason: &'static str },
    #[error("report prompt is not an unchanged regular file committed at HEAD: {path:?}")]
    NotCommitted { path: PathBuf },
    #[error("report prompt or source changed during capture: {path:?}")]
    Changed { path: PathBuf },
    #[error("report prompt exceeds {MAX_REPORT_PROMPT_BYTES} bytes: {path:?}")]
    TooLarge { path: PathBuf },
    #[error("invalid report prompt text at {path:?}: {reason}")]
    InvalidText { path: PathBuf, reason: &'static str },
    #[error("report prompt Git operation failed: {operation}")]
    Git { operation: &'static str },
    #[error("report prompt I/O failed at {path:?}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

type Result<T> = std::result::Result<T, ReportPromptError>;

/// Blocking, read-only capture; run outside the SQLite writer. Only the selected
/// prompt must match HEAD/index byte-for-byte. Unrelated dirty files are allowed.
/// Prompt revision is independent of the experiment generation's source revision.
pub fn load_report_prompt(project: &Project, config: &ReportConfig) -> Result<ReportPrompt> {
    capture(project, config, || Ok(()))
}

fn capture(
    project: &Project,
    config: &ReportConfig,
    after_read: impl FnOnce() -> Result<()>,
) -> Result<ReportPrompt> {
    let root = &project.root;
    if !root.is_absolute() || io(root, root.canonicalize())? != *root {
        return Err(unsafe_path(
            root,
            "project root must be canonical and absolute",
        ));
    }
    let relative = if config.prompt_file.is_absolute() {
        config
            .prompt_file
            .strip_prefix(root)
            .map_err(|_| unsafe_path(&config.prompt_file, "outside the project root"))?
    } else {
        &config.prompt_file
    };
    if relative.as_os_str().is_empty()
        || relative.to_str().is_none()
        || relative
            .components()
            .any(|part| !matches!(part, Component::Normal(name) if name != ".git"))
    {
        return Err(unsafe_path(
            relative,
            "expected a normal project-relative UTF-8 path",
        ));
    }
    let path = root.join(relative);
    let mut directories = Vec::new();
    let mut parent = root.clone();
    check_directory(&parent, &mut directories)?;
    if let Some(ancestors) = relative.parent() {
        for component in ancestors.components() {
            parent.push(component);
            check_directory(&parent, &mut directories)?;
        }
    }
    let named = io(&path, fs::symlink_metadata(&path))?;
    if !named.is_file() {
        return Err(unsafe_path(&path, "expected a regular non-symlink file"));
    }
    let revision = head(root)?;
    let tree = git(
        root,
        "read committed prompt",
        &[
            OsStr::new("ls-tree"),
            OsStr::new("-z"),
            OsStr::new(&revision),
            OsStr::new("--"),
            relative.as_os_str(),
        ],
        None,
    )?;
    let tree_entry = entry(&tree, relative, false)
        .ok_or_else(|| ReportPromptError::NotCommitted { path: path.clone() })?;
    check_index(root, relative, &tree_entry)?;

    let mut file = io(
        &path,
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(&path),
    )?;
    let before = io(&path, file.metadata())?;
    if !before.is_file() || !same_file(&named, &before) {
        return Err(ReportPromptError::Changed { path });
    }
    let descriptor_path = io(
        &path,
        fs::read_link(format!("/proc/self/fd/{}", file.as_raw_fd())),
    )?;
    if descriptor_path != path {
        return Err(ReportPromptError::Changed { path });
    }
    if before.len() > MAX_REPORT_PROMPT_BYTES {
        return Err(ReportPromptError::TooLarge { path });
    }
    let mut bytes = Vec::new();
    io(
        &path,
        (&mut file)
            .take(MAX_REPORT_PROMPT_BYTES + 1)
            .read_to_end(&mut bytes),
    )?;
    if bytes.len() as u64 > MAX_REPORT_PROMPT_BYTES {
        return Err(ReportPromptError::TooLarge { path });
    }
    if !same_file(&before, &io(&path, file.metadata())?) {
        return Err(ReportPromptError::Changed { path });
    }
    let blob = oid(
        &git(
            root,
            "hash prompt bytes",
            &[OsStr::new("hash-object"), OsStr::new("--stdin")],
            Some(&bytes),
        )?,
        "hash prompt bytes",
    )?;
    if blob != tree_entry.1 {
        return Err(ReportPromptError::NotCommitted { path });
    }
    let sha256 = format!("sha256:{:x}", Sha256::digest(&bytes));
    let text = String::from_utf8(bytes).map_err(|_| ReportPromptError::InvalidText {
        path: path.clone(),
        reason: "expected UTF-8",
    })?;
    if text.trim().is_empty() || text.contains('\0') {
        return Err(ReportPromptError::InvalidText {
            path,
            reason: "expected nonempty text without NUL",
        });
    }
    after_read()?;
    check_index(root, relative, &tree_entry)?;
    if head(root)? != revision || !same_file(&before, &io(&path, fs::symlink_metadata(&path))?) {
        return Err(ReportPromptError::Changed { path });
    }
    for (directory, device, inode) in directories {
        let current = io(&directory, fs::symlink_metadata(&directory))?;
        if !current.is_dir() || current.dev() != device || current.ino() != inode {
            return Err(ReportPromptError::Changed { path: directory });
        }
    }
    Ok(ReportPrompt {
        schema_version: REPORT_PROMPT_VERSION,
        project_id: project.id,
        relative_path: relative.to_path_buf(),
        git_revision: revision,
        git_blob_id: blob,
        sha256,
        text,
    })
}

fn check_directory(path: &Path, directories: &mut Vec<(PathBuf, u64, u64)>) -> Result<()> {
    let metadata = io(path, fs::symlink_metadata(path))?;
    if !metadata.is_dir() {
        return Err(unsafe_path(path, "expected a real directory"));
    }
    directories.push((path.to_path_buf(), metadata.dev(), metadata.ino()));
    Ok(())
}

fn same_file(left: &Metadata, right: &Metadata) -> bool {
    left.dev() == right.dev()
        && left.ino() == right.ino()
        && left.len() == right.len()
        && left.mode() == right.mode()
        && left.mtime() == right.mtime()
        && left.mtime_nsec() == right.mtime_nsec()
        && left.ctime() == right.ctime()
        && left.ctime_nsec() == right.ctime_nsec()
}

fn unsafe_path(path: &Path, reason: &'static str) -> ReportPromptError {
    ReportPromptError::UnsafePath {
        path: path.to_path_buf(),
        reason,
    }
}

fn io<T>(path: &Path, result: std::io::Result<T>) -> Result<T> {
    result.map_err(|source| ReportPromptError::Io {
        path: path.to_path_buf(),
        source,
    })
}

fn head(root: &Path) -> Result<String> {
    oid(
        &git(
            root,
            "resolve prompt revision",
            &[
                OsStr::new("rev-parse"),
                OsStr::new("--verify"),
                OsStr::new("--end-of-options"),
                OsStr::new("HEAD^{commit}"),
            ],
            None,
        )?,
        "resolve prompt revision",
    )
}

fn oid(bytes: &[u8], operation: &'static str) -> Result<String> {
    let value = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    if !matches!(value.len(), 40 | 64) || !value.iter().all(u8::is_ascii_hexdigit) {
        return Err(ReportPromptError::Git { operation });
    }
    String::from_utf8(value.to_vec()).map_err(|_| ReportPromptError::Git { operation })
}

// Both formats are NUL-delimited; never trim or split the filename itself.
fn entry(bytes: &[u8], path: &Path, index: bool) -> Option<(String, String)> {
    let raw = bytes.strip_suffix(b"\0")?;
    let (header, name) = raw.split_at(raw.iter().position(|byte| *byte == b'\t')?);
    if name.get(1..)? != path.as_os_str().as_encoded_bytes() {
        return None;
    }
    let fields: Vec<_> = std::str::from_utf8(header).ok()?.split(' ').collect();
    let (mode, blob) = match fields.as_slice() {
        [mode @ ("100644" | "100755"), "blob", blob] if !index => (*mode, *blob),
        [mode @ ("100644" | "100755"), blob, "0"] if index => (*mode, *blob),
        _ => return None,
    };
    let blob = oid(blob.as_bytes(), "parse prompt object identity").ok()?;
    Some((mode.into(), blob))
}

fn check_index(root: &Path, path: &Path, expected: &(String, String)) -> Result<()> {
    let bytes = git(
        root,
        "read prompt index",
        &[
            OsStr::new("ls-files"),
            OsStr::new("--stage"),
            OsStr::new("-z"),
            OsStr::new("--"),
            path.as_os_str(),
        ],
        None,
    )?;
    if entry(&bytes, path, true).as_ref() != Some(expected) {
        return Err(ReportPromptError::NotCommitted {
            path: root.join(path),
        });
    }
    Ok(())
}

fn git(
    root: &Path,
    operation: &'static str,
    args: &[&OsStr],
    input: Option<&[u8]>,
) -> Result<Vec<u8>> {
    let failed = || ReportPromptError::Git { operation };
    let mut command = Command::new("git");
    command.env_clear();
    if let Some(path) = std::env::var_os("PATH") {
        command.env("PATH", path);
    }
    command
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .env("GIT_NO_REPLACE_OBJECTS", "1")
        .env("GIT_NO_LAZY_FETCH", "1")
        .env("GIT_OPTIONAL_LOCKS", "0")
        .env("GIT_TERMINAL_PROMPT", "0")
        .arg("--literal-pathspecs")
        .arg("-C")
        .arg(root)
        .arg("-c")
        .arg("core.fsmonitor=false")
        .args(args)
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = command.spawn().map_err(|_| failed())?;
    let result = (|| {
        if let Some(input) = input {
            child
                .stdin
                .take()
                .ok_or_else(failed)?
                .write_all(input)
                .map_err(|_| failed())?;
        }
        let mut bytes = Vec::new();
        child
            .stdout
            .take()
            .ok_or_else(failed)?
            .take(MAX_GIT_OUTPUT_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| failed())?;
        if bytes.len() as u64 > MAX_GIT_OUTPUT_BYTES {
            return Err(failed());
        }
        if !child.wait().map_err(|_| failed())?.success() {
            return Err(failed());
        }
        Ok(bytes)
    })();
    if result.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(root: &Path, args: &[&str]) -> Result<()> {
        let args: Vec<_> = args.iter().map(OsStr::new).collect();
        git(root, "prompt race fixture", &args, None)?;
        Ok(())
    }

    #[test]
    fn capture_rejects_file_head_index_and_parent_changes()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        for mutation in ["file", "head", "index", "parent"] {
            let temporary = tempfile::TempDir::new()?;
            let root = temporary.path().join("project");
            crate::initialize_project(&root, false)?;
            command(&root, &["init", "-q", "--template="])?;
            command(&root, &["config", "user.name", "Igor Prompt Race"])?;
            command(&root, &["config", "user.email", "igor@example.invalid"])?;
            command(&root, &["add", ".igor"])?;
            command(
                &root,
                &["-c", "commit.gpgSign=false", "commit", "-qm", "prompt"],
            )?;
            let project = Project {
                id: ProjectId::new(),
                name: "race fixture".into(),
                config_path: root.join(".igor/project.toml"),
                root: root.canonicalize()?,
            };
            let path = root.join(".igor/report-prompt.md");
            let result = capture(&project, &ReportConfig::default(), || {
                match mutation {
                    "file" => io(&path, fs::write(&path, "new bytes after capture"))?,
                    "head" => command(
                        &root,
                        &[
                            "-c",
                            "commit.gpgSign=false",
                            "commit",
                            "--allow-empty",
                            "-qm",
                            "new HEAD",
                        ],
                    )?,
                    "index" => command(&root, &["rm", "--cached", ".igor/report-prompt.md"])?,
                    "parent" => {
                        let directory = root.join(".igor");
                        io(&directory, fs::rename(&directory, root.join("old-igor")))?;
                        io(&directory, fs::create_dir(&directory))?;
                        io(
                            &path,
                            fs::copy(root.join("old-igor/report-prompt.md"), &path),
                        )?;
                    }
                    _ => unreachable!(),
                }
                Ok(())
            });
            assert!(
                matches!(
                    result,
                    Err(ReportPromptError::Changed { .. } | ReportPromptError::NotCommitted { .. })
                ),
                "mutation {mutation}: {result:?}"
            );
        }
        Ok(())
    }
}
