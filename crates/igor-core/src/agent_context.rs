use std::{
    collections::BTreeMap,
    fs::{self, File, Metadata, OpenOptions, Permissions},
    io::{self, Read, Write},
    os::{
        fd::AsRawFd,
        unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt},
    },
    path::{Component, Path, PathBuf},
};

use nix::{
    fcntl::{OFlag, openat},
    sys::stat::{Mode, mkdirat},
    unistd::{UnlinkatFlags, unlinkat},
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

use crate::{
    AGENT_PROJECTION_VERSION, ActionId, AgentModel, AgentRequest, FamilyId, GenerationId,
    ProjectId, REPORT_CONTEXT_VERSION, ReportContext, ReportId, ReportPrompt,
};

pub const AGENT_CONTEXT_VERSION: u32 = 2;
pub const MAX_AGENT_CONTEXT_BYTES: u64 = 16 * 1024 * 1024;
pub const MAX_PREVIOUS_REPORT_BYTES: u64 = 1024 * 1024;
pub const MAX_AGENT_REPORT_INPUT_BYTES: u64 = 32 * 1024 * 1024;
pub const AGENT_REPORT_INPUT_VERSION: u32 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AgentContextFile {
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AgentContextPrompt {
    pub schema_version: u32,
    pub relative_path: PathBuf,
    pub git_revision: String,
    pub git_blob_id: String,
    pub sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct AgentContextManifest {
    pub schema_version: u32,
    pub action_id: ActionId,
    pub report_run_id: ReportId,
    pub project_id: ProjectId,
    pub family_id: FamilyId,
    pub generation_id: GenerationId,
    pub source_context_sha256: String,
    pub projection_version: u32,
    pub projected_context_sha256: String,
    pub prompt: AgentContextPrompt,
    /// Data files only; manifest.json cannot contain its own digest.
    pub files: BTreeMap<String, AgentContextFile>,
}

#[derive(Debug, Error)]
pub enum AgentContextError {
    #[error("invalid agent context: {reason}")]
    InvalidInput { reason: &'static str },
    #[error("agent context rejected sensitive or local content in {field}")]
    SensitiveContent { field: &'static str },
    #[error("agent context exceeds its {limit_bytes}-byte limit")]
    TooLarge { limit_bytes: u64 },
    #[error("unsafe agent context path {path:?}: {reason}")]
    UnsafePath { path: PathBuf, reason: &'static str },
    #[error("agent context identity or bytes changed at {path:?}")]
    Changed { path: PathBuf },
    #[error("unknown entry in agent context: {path:?}")]
    UnexpectedEntry { path: PathBuf },
    #[error("cannot serialize agent context: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("agent context {operation} failed at {path:?}: {source}")]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
}

type Result<T> = std::result::Result<T, AgentContextError>;
type PayloadFiles = Vec<(String, Vec<u8>)>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Identity {
    device: u64,
    inode: u64,
}

impl Identity {
    fn of(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

#[derive(Debug)]
struct OwnedFile {
    identity: Identity,
    mode: u32,
    content: AgentContextFile,
}

/// Private allowlisted materialization, not an OS sandbox. Keep this owner alive
/// while an adapter uses the path. Drop conservatively removes only owned bytes;
/// explicit cleanup reports changed/unknown entries and can be retried.
#[derive(Debug)]
pub struct AgentContextDirectory {
    path: PathBuf,
    name: String,
    base: File,
    directory: File,
    ancestors: Vec<(PathBuf, Identity)>,
    identity: Identity,
    directory_mode: u32,
    owner: u32,
    files: BTreeMap<String, OwnedFile>,
    manifest: AgentContextManifest,
    manifest_sha256: String,
    removed: bool,
    cleaned: bool,
}

impl AgentContextDirectory {
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
    #[must_use]
    pub fn manifest(&self) -> &AgentContextManifest {
        &self.manifest
    }
    #[must_use]
    pub fn manifest_sha256(&self) -> &str {
        &self.manifest_sha256
    }

    /// Binds an adapter request to this verified bundle and its frozen prompt.
    /// Keep the directory owner alive until generation and cleanup finish.
    pub fn agent_request(
        &self,
        prompt: &ReportPrompt,
        model: Option<AgentModel>,
    ) -> Result<AgentRequest> {
        let identity = &self.manifest.prompt;
        if prompt.project_id() != self.manifest.project_id
            || prompt.sha256() != identity.sha256
            || prompt.schema_version() != identity.schema_version
            || prompt.relative_path() != identity.relative_path
            || prompt.git_revision() != identity.git_revision
            || prompt.git_blob_id() != identity.git_blob_id
        {
            return Err(AgentContextError::InvalidInput {
                reason: "prompt does not match staged context",
            });
        }
        self.verify()?;
        let context = self.read_owned("context.json")?;
        let previous = if self.manifest.files.contains_key("previous-report.md") {
            Some(
                String::from_utf8(self.read_owned("previous-report.md")?).map_err(|_| {
                    AgentContextError::InvalidInput {
                        reason: "invalid staged previous report",
                    }
                })?,
            )
        } else {
            None
        };
        #[derive(Serialize)]
        struct Input<'a> {
            schema_version: u32,
            report_prompt: &'a str,
            report_context: serde_json::Value,
            previous_report: Option<String>,
        }
        let input = Input {
            schema_version: AGENT_REPORT_INPUT_VERSION,
            report_prompt: prompt.text(),
            report_context: serde_json::from_slice(&context)?,
            previous_report: previous,
        };
        let mut writer = BoundedJson {
            bytes: Vec::new(),
            remaining: MAX_AGENT_REPORT_INPUT_BYTES,
            full: false,
        };
        if let Err(error) = serde_json::to_writer(&mut writer, &input) {
            if writer.full {
                return Err(AgentContextError::TooLarge {
                    limit_bytes: MAX_AGENT_REPORT_INPUT_BYTES,
                });
            }
            return Err(error.into());
        }
        self.verify_namespace()?;
        AgentRequest::new(
            self.manifest.action_id,
            self.manifest.report_run_id,
            self.path.clone(),
            prompt.text().into(),
            model,
        )
        .map(|request| {
            request.with_report_input(
                writer.bytes,
                crate::AgentReportBinding {
                    project_id: self.manifest.project_id,
                    family_id: self.manifest.family_id,
                    generation_id: self.manifest.generation_id,
                    source_context_sha256: self.manifest.source_context_sha256.clone(),
                    prompt_sha256: self.manifest.prompt.sha256.clone(),
                },
            )
        })
        .map_err(|_| AgentContextError::InvalidInput {
            reason: "invalid staged adapter request",
        })
    }

    fn read_owned(&self, name: &str) -> Result<Vec<u8>> {
        self.verify_namespace()?;
        self.inspect(name, false)?;
        let path = self.path.join(name);
        let expected = self.files.get(name).ok_or_else(|| changed(&path))?;
        let mut file = File::from(operation(
            &path,
            "open frozen input",
            openat(
                &self.directory,
                name,
                OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
                Mode::empty(),
            )
            .map_err(io::Error::from),
        )?);
        let before = operation(&path, "inspect frozen input", file.metadata())?;
        if !before.is_file()
            || Identity::of(&before) != expected.identity
            || before.nlink() != 1
            || before.uid() != self.owner
            || before.mode() & 0o7777 != expected.mode
            || before.len() != expected.content.size_bytes
        {
            return Err(changed(&path));
        }
        let mut bytes = Vec::new();
        operation(
            &path,
            "read frozen input",
            (&mut file)
                .take(expected.content.size_bytes + 1)
                .read_to_end(&mut bytes),
        )?;
        let after = operation(&path, "reinspect frozen input", file.metadata())?;
        let named = operation(
            &path,
            "reinspect frozen input path",
            fs::symlink_metadata(&path),
        )?;
        if digest(&bytes) != expected.content
            || !same_state(&before, &after)
            || !same_state(&after, &named)
        {
            return Err(changed(&path));
        }
        Ok(bytes)
    }

    /// Validates exact entries, identities, permissions, sizes and digests.
    pub fn verify(&self) -> Result<()> {
        self.preflight(false)
    }

    /// No recursive deletion. A failed preflight preserves every remaining file.
    /// Missing owned files are allowed during cleanup, including after partial I/O.
    pub fn cleanup(&mut self) -> Result<()> {
        self.cleanup_with_sync(File::sync_all)
    }

    fn cleanup_with_sync(&mut self, sync: impl FnOnce(&File) -> io::Result<()>) -> Result<()> {
        if self.cleaned {
            return Ok(());
        }
        if !self.removed {
            self.preflight(true)?;
            for name in self.files.keys() {
                self.verify_namespace()?;
                if self.inspect(name, true)? {
                    operation(
                        &self.path.join(name),
                        "unlink owned file",
                        unlinkat(&self.directory, name.as_str(), UnlinkatFlags::NoRemoveDir)
                            .map_err(io::Error::from),
                    )?;
                }
            }
            self.verify_namespace()?;
            operation(
                &self.path,
                "remove empty directory",
                unlinkat(&self.base, self.name.as_str(), UnlinkatFlags::RemoveDir)
                    .map_err(io::Error::from),
            )?;
            self.removed = true;
        }
        operation(&self.path, "sync parent after cleanup", sync(&self.base))?;
        self.cleaned = true;
        Ok(())
    }

    fn verify_namespace(&self) -> Result<()> {
        for (path, identity) in &self.ancestors {
            let metadata = operation(path, "inspect ancestor", fs::symlink_metadata(path))?;
            if !metadata.is_dir() || Identity::of(&metadata) != *identity {
                return Err(changed(path));
            }
        }
        let base_path = self.path.parent().ok_or_else(|| changed(&self.path))?;
        let base = operation(base_path, "inspect base", self.base.metadata())?;
        if base.uid() != self.owner || base.mode() & 0o022 != 0 {
            return Err(changed(base_path));
        }
        let named = open_directory(&self.base, &self.name, OFlag::O_PATH)
            .map_err(|_| changed(&self.path))?;
        let metadata = operation(&self.path, "inspect directory", named.metadata())?;
        if Identity::of(&metadata) != self.identity
            || metadata.uid() != self.owner
            || metadata.mode() & 0o7777 != self.directory_mode
        {
            return Err(changed(&self.path));
        }
        Ok(())
    }

    fn preflight(&self, allow_missing: bool) -> Result<()> {
        if self.cleaned {
            return Err(changed(&self.path));
        }
        self.verify_namespace()?;
        // No files means staging failed before populating the newly owned dir.
        // rmdir alone remains safe even when its initial umask denies reading it.
        if !self.files.is_empty() {
            let anchored = format!("/proc/self/fd/{}", self.directory.as_raw_fd());
            for entry in operation(&self.path, "list owned directory", fs::read_dir(anchored))? {
                let entry = operation(&self.path, "read owned entry", entry)?;
                let name = entry.file_name();
                if !name
                    .to_str()
                    .is_some_and(|name| self.files.contains_key(name))
                {
                    return Err(AgentContextError::UnexpectedEntry {
                        path: self.path.join(name),
                    });
                }
            }
        }
        for name in self.files.keys() {
            self.inspect(name, allow_missing)?;
        }
        Ok(())
    }

    fn inspect(&self, name: &str, allow_missing: bool) -> Result<bool> {
        let path = self.path.join(name);
        let before = match fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if allow_missing && error.kind() == io::ErrorKind::NotFound => {
                return Ok(false);
            }
            Err(source) => {
                return Err(AgentContextError::Io {
                    operation: "inspect owned file",
                    path,
                    source,
                });
            }
        };
        let expected = self.files.get(name).ok_or_else(|| changed(&path))?;
        if !before.is_file()
            || before.nlink() != 1
            || before.uid() != self.owner
            || before.mode() & 0o7777 != expected.mode
            || Identity::of(&before) != expected.identity
            || before.len() != expected.content.size_bytes
        {
            return Err(changed(&path));
        }
        let mut file = File::from(operation(
            &path,
            "open owned file",
            openat(
                &self.directory,
                name,
                OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
                Mode::empty(),
            )
            .map_err(io::Error::from),
        )?);
        let opened = operation(&path, "inspect opened file", file.metadata())?;
        if !same_state(&before, &opened) {
            return Err(changed(&path));
        }
        let mut hash = Sha256::new();
        let mut size = 0_u64;
        let mut buffer = [0_u8; 64 * 1024];
        let mut bounded = (&mut file).take(expected.content.size_bytes + 1);
        loop {
            let read = operation(&path, "hash owned file", bounded.read(&mut buffer))?;
            if read == 0 {
                break;
            }
            hash.update(&buffer[..read]);
            size += read as u64;
        }
        let after = operation(&path, "reinspect owned file", file.metadata())?;
        let named = operation(&path, "reinspect named file", fs::symlink_metadata(&path))?;
        if size != expected.content.size_bytes
            || format!("sha256:{:x}", hash.finalize()) != expected.content.sha256
            || !same_state(&opened, &after)
            || !same_state(&after, &named)
        {
            return Err(changed(&path));
        }
        Ok(true)
    }

    fn write_file(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        self.verify_namespace()?;
        let path = self.path.join(name);
        let mut file = File::from(operation(
            &path,
            "create private file",
            openat(
                &self.directory,
                name,
                OFlag::O_RDWR
                    | OFlag::O_CREAT
                    | OFlag::O_EXCL
                    | OFlag::O_NOFOLLOW
                    | OFlag::O_NONBLOCK
                    | OFlag::O_CLOEXEC,
                Mode::S_IRUSR | Mode::S_IWUSR,
            )
            .map_err(io::Error::from),
        )?);
        let metadata = operation(&path, "inspect new file", file.metadata())?;
        self.files.insert(
            name.into(),
            OwnedFile {
                identity: Identity::of(&metadata),
                mode: metadata.mode() & 0o7777,
                content: digest(&[]),
            },
        );
        operation(
            &path,
            "set private permissions",
            file.set_permissions(Permissions::from_mode(0o600)),
        )?;
        let entry = self.files.get_mut(name).ok_or_else(|| changed(&path))?;
        entry.mode = 0o600;
        let mut writer = FileWriter {
            file: &mut file,
            hash: Sha256::new(),
            size: 0,
        };
        let result = writer.write_all(bytes);
        entry.content = AgentContextFile {
            size_bytes: writer.size,
            sha256: format!("sha256:{:x}", writer.hash.finalize()),
        };
        operation(&path, "write context file", result)?;
        operation(&path, "sync context file", file.sync_all())
    }
}

impl Drop for AgentContextDirectory {
    fn drop(&mut self) {
        if let Err(error) = self.cleanup() {
            tracing::debug!(%error, "preserved changed or unfinished agent context");
        }
    }
}

/// Builds only fixed-name data files from supplied snapshots; no project or
/// artifact paths are read. Previous Markdown is supplied as bounded text.
/// Returns only after complete files, manifest and directories are synced.
/// Blocking filesystem work; run outside the SQLite writer.
/// Every view derives from the report-only projection; caller-supplied text is
/// checked for recognizable credentials/host paths, not proven secret-free.
pub fn stage_agent_report_context(
    base: &Path,
    action_id: ActionId,
    report_run_id: ReportId,
    context: &ReportContext,
    prompt: &ReportPrompt,
    previous_report: Option<&str>,
) -> Result<AgentContextDirectory> {
    stage(
        base,
        action_id,
        report_run_id,
        context,
        prompt,
        previous_report,
        |_, _| Ok(()),
    )
}

fn stage(
    base: &Path,
    action_id: ActionId,
    report_run_id: ReportId,
    context: &ReportContext,
    prompt: &ReportPrompt,
    previous_report: Option<&str>,
    mut after_file: impl FnMut(&AgentContextDirectory, &str) -> Result<()>,
) -> Result<AgentContextDirectory> {
    let (manifest, payloads) =
        payloads(action_id, report_run_id, context, prompt, previous_report)?;
    let owner = operation(base, "identify owner", fs::metadata("/proc/self"))?.uid();
    let ancestors = ancestors(base)?;
    let base_file = operation(
        base,
        "open context base",
        OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
            .open(base),
    )?;
    let metadata = operation(base, "inspect context base", base_file.metadata())?;
    if ancestors.last().map(|(_, id)| *id) != Some(Identity::of(&metadata))
        || metadata.uid() != owner
        || metadata.mode() & 0o022 != 0
    {
        return Err(unsafe_path(
            base,
            "base must be owned by this user and not group/other writable",
        ));
    }
    let name = format!("report-context-{}", Uuid::new_v4());
    let path = base.join(&name);
    operation(
        &path,
        "create private directory",
        mkdirat(&base_file, name.as_str(), Mode::S_IRWXU).map_err(io::Error::from),
    )?;
    let directory = operation(
        &path,
        "identify new directory",
        open_directory(&base_file, &name, OFlag::O_PATH),
    )?;
    let metadata = operation(&path, "inspect new directory", directory.metadata())?;
    let manifest_sha256 = digest(
        payloads
            .last()
            .ok_or(AgentContextError::InvalidInput {
                reason: "missing manifest",
            })?
            .1
            .as_slice(),
    )
    .sha256;
    let mut owned = AgentContextDirectory {
        path,
        name,
        base: base_file,
        directory,
        ancestors,
        identity: Identity::of(&metadata),
        directory_mode: metadata.mode() & 0o7777,
        owner,
        files: BTreeMap::new(),
        manifest,
        manifest_sha256,
        removed: false,
        cleaned: false,
    };
    owned.verify_namespace()?;
    owned.directory = operation(
        &owned.path,
        "open private directory",
        open_directory(&owned.base, &owned.name, OFlag::O_RDONLY),
    )?;
    let opened = operation(
        &owned.path,
        "verify opened directory",
        owned.directory.metadata(),
    )?;
    if Identity::of(&opened) != owned.identity
        || opened.uid() != owner
        || opened.mode() & 0o7777 != owned.directory_mode
    {
        return Err(changed(&owned.path));
    }
    owned.verify_namespace()?;
    operation(
        &owned.path,
        "set private directory permissions",
        owned
            .directory
            .set_permissions(Permissions::from_mode(0o700)),
    )?;
    owned.directory_mode = 0o700;
    for (name, bytes) in payloads {
        owned.write_file(&name, &bytes)?;
        after_file(&owned, &name)?;
    }
    operation(
        &owned.path,
        "sync complete context",
        owned.directory.sync_all(),
    )?;
    operation(base, "sync context base", owned.base.sync_all())?;
    owned.verify()?;
    Ok(owned)
}

fn payloads(
    action_id: ActionId,
    report_run_id: ReportId,
    context: &ReportContext,
    prompt: &ReportPrompt,
    previous: Option<&str>,
) -> Result<(AgentContextManifest, PayloadFiles)> {
    if context.schema_version != REPORT_CONTEXT_VERSION
        || context.family.project_id != prompt.project_id()
    {
        return Err(AgentContextError::InvalidInput {
            reason: "context version or prompt/project identity differs",
        });
    }
    if context
        .primary_metrics
        .iter()
        .flatten()
        .flat_map(|series| &series.values)
        .any(|value| !value.value.is_finite())
        || context
            .members
            .iter()
            .flat_map(|member| &member.attempts)
            .flat_map(|attempt| &attempt.metrics.metrics)
            .any(|(_, value)| !value.is_finite())
    {
        return Err(AgentContextError::InvalidInput {
            reason: "nonfinite metric observation",
        });
    }
    if previous.is_some_and(|text| text.len() as u64 > MAX_PREVIOUS_REPORT_BYTES) {
        return Err(AgentContextError::TooLarge {
            limit_bytes: MAX_PREVIOUS_REPORT_BYTES,
        });
    }
    crate::agent_projection::check_prompt_path(prompt.relative_path())?;
    crate::agent_projection::check_text(prompt.text(), "prompt")?;
    if let Some(previous) = previous {
        crate::agent_projection::check_text(previous, "previous report")?;
    }
    // Link back to the exact internal source without writing it into agent files.
    let source_context_sha256 = source_context_hash(context)?;
    let family_id = context.family.id;
    let generation_id = context.generation.identity.id;
    let context = crate::agent_projection::project(context)?;
    let mut files = Payloads::default();
    files.raw("prompt.md", prompt.text().as_bytes())?;
    files.json("context.json", &context)?;
    #[derive(Serialize)]
    struct FamilyView<'a> {
        schema_version: u32,
        family: &'a crate::agent_projection::Family,
        generation: &'a crate::agent_projection::Generation<'a>,
        required_seeds: &'a [crate::Seed],
        history: &'a [crate::agent_projection::Generation<'a>],
        repairs: &'a [crate::agent_projection::Repair],
        tools: &'a crate::agent_projection::Tools<'a>,
        ready: bool,
    }
    files.json(
        "family.json",
        &FamilyView {
            schema_version: context.schema_version,
            family: &context.family,
            generation: &context.generation,
            required_seeds: context.required_seeds,
            history: &context.history,
            repairs: &context.repairs,
            tools: &context.tools,
            ready: context.ready,
        },
    )?;
    files.json("metrics.json", &context.primary_metrics)?;
    files.json("attempts.json", &context.members)?;
    #[derive(Serialize)]
    struct Artifacts<'a> {
        job_id: crate::JobId,
        seed: crate::Seed,
        attempt_id: crate::AttemptId,
        artifacts: &'a [crate::agent_projection::Artifact<'a>],
    }
    let artifacts: Vec<_> = context
        .members
        .iter()
        .flat_map(|member| {
            member.attempts.iter().map(move |attempt| Artifacts {
                job_id: member.job_id,
                seed: member.seed,
                attempt_id: attempt.attempt_id,
                artifacts: &attempt.artifacts,
            })
        })
        .collect();
    files.json("artifacts.json", &artifacts)?;
    if let Some(previous) = previous {
        files.raw("previous-report.md", previous.as_bytes())?;
    }
    let entries: BTreeMap<_, _> = files
        .data
        .iter()
        .map(|(name, bytes)| (name.clone(), digest(bytes)))
        .collect();
    let manifest = AgentContextManifest {
        schema_version: AGENT_CONTEXT_VERSION,
        action_id,
        report_run_id,
        project_id: prompt.project_id(),
        family_id,
        generation_id,
        source_context_sha256,
        projection_version: AGENT_PROJECTION_VERSION,
        projected_context_sha256: entries
            .get("context.json")
            .ok_or(AgentContextError::InvalidInput {
                reason: "missing source context",
            })?
            .sha256
            .clone(),
        prompt: AgentContextPrompt {
            schema_version: prompt.schema_version(),
            relative_path: prompt.relative_path().to_path_buf(),
            git_revision: prompt.git_revision().into(),
            git_blob_id: prompt.git_blob_id().into(),
            sha256: prompt.sha256().into(),
        },
        files: entries,
    };
    files.json("manifest.json", &manifest)?;
    Ok((manifest, files.data))
}

#[derive(Default)]
struct Payloads {
    data: PayloadFiles,
    size: u64,
}

impl Payloads {
    fn raw(&mut self, name: &str, bytes: &[u8]) -> Result<()> {
        if bytes.len() as u64 > MAX_AGENT_CONTEXT_BYTES - self.size {
            return Err(AgentContextError::TooLarge {
                limit_bytes: MAX_AGENT_CONTEXT_BYTES,
            });
        }
        self.size += bytes.len() as u64;
        self.data.push((name.into(), bytes.to_vec()));
        Ok(())
    }
    fn json(&mut self, name: &str, value: &impl Serialize) -> Result<()> {
        let mut writer = BoundedJson {
            bytes: Vec::new(),
            remaining: MAX_AGENT_CONTEXT_BYTES - self.size,
            full: false,
        };
        if let Err(error) = serde_json::to_writer(&mut writer, value) {
            if writer.full {
                return Err(AgentContextError::TooLarge {
                    limit_bytes: MAX_AGENT_CONTEXT_BYTES,
                });
            }
            return Err(error.into());
        }
        self.size += writer.bytes.len() as u64;
        self.data.push((name.into(), writer.bytes));
        Ok(())
    }
}

struct BoundedJson {
    bytes: Vec<u8>,
    remaining: u64,
    full: bool,
}

pub(crate) fn source_context_hash(context: &ReportContext) -> Result<String> {
    let mut source = SourceHash {
        hash: Sha256::new(),
        size: 0,
        full: false,
    };
    if let Err(error) = serde_json::to_writer(&mut source, context) {
        if source.full {
            return Err(AgentContextError::TooLarge {
                limit_bytes: MAX_AGENT_CONTEXT_BYTES,
            });
        }
        return Err(error.into());
    }
    Ok(format!("sha256:{:x}", source.hash.finalize()))
}

struct SourceHash {
    hash: Sha256,
    size: u64,
    full: bool,
}
impl Write for SourceHash {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > MAX_AGENT_CONTEXT_BYTES - self.size {
            self.full = true;
            return Err(io::Error::other("source context size limit"));
        }
        self.hash.update(bytes);
        self.size += bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Write for BoundedJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.remaining {
            self.full = true;
            return Err(io::Error::other("context size limit"));
        }
        self.bytes.extend_from_slice(bytes);
        self.remaining -= bytes.len() as u64;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct FileWriter<'a> {
    file: &'a mut File,
    hash: Sha256,
    size: u64,
}
impl Write for FileWriter<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.file.write(bytes)?;
        self.hash.update(&bytes[..written]);
        self.size += written as u64;
        Ok(written)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

fn digest(bytes: &[u8]) -> AgentContextFile {
    AgentContextFile {
        size_bytes: bytes.len() as u64,
        sha256: format!("sha256:{:x}", Sha256::digest(bytes)),
    }
}
fn open_directory(base: &File, name: &str, access: OFlag) -> io::Result<File> {
    openat(
        base,
        name,
        access | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(io::Error::from)
}
fn ancestors(base: &Path) -> Result<Vec<(PathBuf, Identity)>> {
    if !base.is_absolute() || operation(base, "canonicalize base", base.canonicalize())? != base {
        return Err(unsafe_path(
            base,
            "base must exist and be canonical/absolute",
        ));
    }
    let mut walked = PathBuf::new();
    let mut result = Vec::new();
    for component in base.components() {
        if !matches!(component, Component::RootDir | Component::Normal(_)) {
            return Err(unsafe_path(base, "base must be normalized"));
        }
        walked.push(component);
        let metadata = operation(
            &walked,
            "inspect base ancestor",
            fs::symlink_metadata(&walked),
        )?;
        if !metadata.is_dir() {
            return Err(unsafe_path(&walked, "expected real directories"));
        }
        result.push((walked.clone(), Identity::of(&metadata)));
    }
    Ok(result)
}
fn same_state(left: &Metadata, right: &Metadata) -> bool {
    Identity::of(left) == Identity::of(right)
        && left.len() == right.len()
        && left.mode() == right.mode()
        && left.uid() == right.uid()
        && left.nlink() == right.nlink()
        && (
            left.mtime(),
            left.mtime_nsec(),
            left.ctime(),
            left.ctime_nsec(),
        ) == (
            right.mtime(),
            right.mtime_nsec(),
            right.ctime(),
            right.ctime_nsec(),
        )
}
fn changed(path: &Path) -> AgentContextError {
    AgentContextError::Changed {
        path: path.to_path_buf(),
    }
}
fn unsafe_path(path: &Path, reason: &'static str) -> AgentContextError {
    AgentContextError::UnsafePath {
        path: path.to_path_buf(),
        reason,
    }
}
fn operation<T>(path: &Path, operation: &'static str, result: io::Result<T>) -> Result<T> {
    result.map_err(|source| AgentContextError::Io {
        operation,
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_failure_cleans_only_its_created_namespace()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::TempDir::new()?;
        let root = temporary.path().join("project");
        crate::initialize_project(&root, false)?;
        for args in [
            vec!["init", "-q", "--template="],
            vec!["add", ".igor"],
            vec!["commit", "-qm", "prompt"],
        ] {
            let mut git = std::process::Command::new("git");
            git.env_clear();
            if let Some(path) = std::env::var_os("PATH") {
                git.env("PATH", path);
            }
            let status = git
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .arg("-C")
                .arg(&root)
                .args([
                    "-c",
                    "user.name=Igor Context Fault",
                    "-c",
                    "user.email=igor@example.invalid",
                    "-c",
                    "commit.gpgSign=false",
                ])
                .args(args)
                .status()?;
            if !status.success() {
                return Err("Git fault fixture setup failed".into());
            }
        }
        let project = crate::Project {
            id: ProjectId::new(),
            name: "fault fixture".into(),
            root: root.canonicalize()?,
            config_path: root.join(".igor/project.toml"),
        };
        let prompt = crate::load_report_prompt(&project, &crate::ReportConfig::default())?;
        let context: ReportContext = serde_json::from_value(serde_json::json!({
            "schema_version":1, "family":{"id":FamilyId::new(), "project_id":project.id, "name":"waiting"},
            "generation":{"identity":{"id":GenerationId::new(),"number":1,"source_revision":"revision","protocol_digest":"protocol"},"status":"incomplete","counts":{}},
            "required_seeds":[7],"members":[],"history":[],"repairs":[],
            "tools":{"igor_context_builder":"0.1.0","extractor":null,"prompt":null,"provider":null,"model":null},
            "ready":false,"primary_metrics":null
        }))?;
        let base = temporary.path().join("contexts");
        fs::create_dir(&base)?;
        let sibling = base.join("sibling.keep");
        fs::write(&sibling, "unrelated bytes")?;
        for fault in ["prompt.md", "manifest.json"] {
            let result = stage(
                &base,
                ActionId::new(),
                ReportId::new(),
                &context,
                &prompt,
                None,
                |owned, name| {
                    if name == fault {
                        return Err(AgentContextError::Io {
                            operation: "injected staging failure",
                            path: owned.path.join(name),
                            source: io::Error::other("injected"),
                        });
                    }
                    Ok(())
                },
            );
            assert!(matches!(
                result,
                Err(AgentContextError::Io {
                    operation: "injected staging failure",
                    ..
                })
            ));
            assert_eq!(fs::read_dir(&base)?.count(), 1);
            assert_eq!(fs::read_to_string(&sibling)?, "unrelated bytes");
        }
        let mut owned = stage_agent_report_context(
            &base,
            ActionId::new(),
            ReportId::new(),
            &context,
            &prompt,
            None,
        )?;
        let path = owned.path().to_path_buf();
        assert!(
            owned
                .cleanup_with_sync(|_| Err(io::Error::other("injected sync failure")))
                .is_err()
        );
        assert!(!path.exists());
        // Reusing the vacated path must never make a sync retry adopt/delete it.
        fs::create_dir(&path)?;
        fs::write(path.join("foreign.keep"), "new owner bytes")?;
        assert!(
            owned
                .cleanup_with_sync(|_| Err(io::Error::other("second sync failure")))
                .is_err()
        );
        owned.cleanup()?;
        drop(owned);
        assert_eq!(
            fs::read_to_string(path.join("foreign.keep"))?,
            "new owner bytes"
        );
        assert_eq!(fs::read_to_string(sibling)?, "unrelated bytes");
        Ok(())
    }
}
