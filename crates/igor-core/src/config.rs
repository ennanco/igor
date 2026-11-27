use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::{OsStr, OsString},
    fmt, fs,
    io::{Read, Write},
    os::unix::fs::MetadataExt,
    os::unix::fs::OpenOptionsExt,
    path::{Component, Path, PathBuf},
};

use serde::{Deserialize, Serialize, de::DeserializeOwned};
use thiserror::Error;

use crate::{PROJECT_CONFIG_VERSION, ProjectConfig};

pub const GLOBAL_CONFIG_VERSION: u32 = 1;
pub const PROJECT_CONFIG_RELATIVE_PATH: &str = ".igor/project.toml";
pub const REPORT_PROMPT_RELATIVE_PATH: &str = ".igor/report-prompt.md";
pub const REDACTED: &str = "<redacted>";
pub const DEFAULT_MAX_CONCURRENT_JOBS: u32 = 1;
pub const MAX_CONCURRENT_JOBS: u32 = 1024;

#[derive(Clone, Eq, PartialEq)]
pub struct SecretString(String);

impl SecretString {
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("SecretString(<redacted>)")
    }
}

impl Serialize for SecretString {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(REDACTED)
    }
}

impl<'de> Deserialize<'de> for SecretString {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        String::deserialize(deserializer).map(Self)
    }
}

#[derive(Clone, Debug)]
pub struct Environment {
    home: PathBuf,
    uid: u32,
    values: BTreeMap<OsString, OsString>,
}

impl Environment {
    pub fn new(
        home: impl Into<PathBuf>,
        uid: u32,
        values: impl IntoIterator<Item = (OsString, OsString)>,
    ) -> Self {
        Self {
            home: home.into(),
            uid,
            values: values.into_iter().collect(),
        }
    }

    pub fn from_process() -> Result<Self, ConfigError> {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .ok_or(ConfigError::Environment {
                variable: "HOME",
                reason: "is not set".into(),
            })?;
        let uid = fs::metadata("/proc/self")
            .map_err(|error| ConfigError::Environment {
                variable: "UID",
                reason: format!("cannot determine from /proc/self: {error}"),
            })?
            .uid();
        Ok(Self::new(home, uid, std::env::vars_os()))
    }

    fn path(&self, name: &'static str) -> Option<PathBuf> {
        self.values.get(OsStr::new(name)).map(PathBuf::from)
    }

    fn xdg_path(&self, name: &'static str, fallback: PathBuf) -> PathBuf {
        self.path(name)
            .filter(|path| path.is_absolute())
            .unwrap_or(fallback)
    }
}

#[derive(Clone, Debug, Default)]
pub struct ConfigOverrides {
    pub global_config: Option<PathBuf>,
    pub project: Option<PathBuf>,
    pub state_dir: Option<PathBuf>,
    pub runtime_dir: Option<PathBuf>,
    pub database: Option<PathBuf>,
    pub log_dir: Option<PathBuf>,
    pub worktree_dir: Option<PathBuf>,
    pub report_dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct GlobalPathConfig {
    pub state_dir: Option<PathBuf>,
    pub runtime_dir: Option<PathBuf>,
    pub database: Option<PathBuf>,
    pub log_dir: Option<PathBuf>,
    pub worktree_dir: Option<PathBuf>,
    pub report_dir: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TelegramConfig {
    pub bot_token: Option<SecretString>,
    pub chat_id: Option<SecretString>,
    pub api_base: Option<String>,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OpenCodeCleanupPeer {
    pub endpoint: String,
    #[serde(default = "cleanup_username")]
    pub username: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<SecretString>,
}
fn cleanup_username() -> String {
    "opencode".into()
}
impl fmt::Debug for OpenCodeCleanupPeer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenCodeCleanupPeer")
            .field("endpoint", &"<configured>")
            .field("has_password", &self.password.is_some())
            .finish()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct AgentCleanupConfig {
    pub opencode: Vec<OpenCodeCleanupPeer>,
    pub retry_seconds: u64,
}
impl Default for AgentCleanupConfig {
    fn default() -> Self {
        Self {
            opencode: Vec::new(),
            retry_seconds: 60,
        }
    }
}
impl AgentCleanupConfig {
    #[must_use]
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
    pub fn normalize(&mut self) -> Result<(), &'static str> {
        if self.opencode.len() > 32 || !(1..=3600).contains(&self.retry_seconds) {
            return Err("invalid agent cleanup limits");
        }
        let mut endpoints = BTreeSet::new();
        for peer in &mut self.opencode {
            if peer.endpoint.len() > 8192 {
                return Err("invalid agent cleanup endpoint");
            }
            let mut url =
                url::Url::parse(&peer.endpoint).map_err(|_| "invalid agent cleanup endpoint")?;
            let loopback = url.host_str().is_some_and(|host| {
                host == "localhost"
                    || host
                        .trim_matches(['[', ']'])
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback())
            });
            if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || peer.username.is_empty()
                || peer.username.len() > 128
                || peer.username.contains(':')
                || peer.username.chars().any(char::is_control)
                || peer.password.as_ref().is_some_and(|value| {
                    value.expose().is_empty()
                        || value.expose().len() > 16384
                        || value.expose().chars().any(char::is_control)
                })
            {
                return Err("invalid agent cleanup peer configuration");
            }
            if !url.path().ends_with('/') {
                url.set_path(&format!("{}/", url.path()));
            }
            peer.endpoint = url.to_string();
            if !endpoints.insert(peer.endpoint.clone()) {
                return Err("duplicate agent cleanup endpoint");
            }
        }
        Ok(())
    }
}

impl TelegramConfig {
    pub fn credentials(&self) -> Option<(&str, &str)> {
        let token = self.bot_token.as_ref()?.expose();
        let chat = self.chat_id.as_ref()?.expose();
        (valid_telegram_token(token) && valid_telegram_chat(chat)).then_some((token, chat))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HostConfig {
    pub cpu_threads: Option<u32>,
    pub memory_bytes: Option<u64>,
    pub gpus: Vec<String>,
    pub discover_gpus: bool,
    pub named_resources: Vec<String>,
    pub max_concurrent_jobs: u32,
}

impl Default for HostConfig {
    fn default() -> Self {
        Self {
            cpu_threads: None,
            memory_bytes: None,
            gpus: Vec::new(),
            discover_gpus: true,
            named_resources: Vec::new(),
            max_concurrent_jobs: DEFAULT_MAX_CONCURRENT_JOBS,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HostConfigUpdate {
    pub cpu_threads: Option<Option<u32>>,
    pub memory_bytes: Option<Option<u64>>,
    pub gpus: Option<Vec<String>>,
    pub discover_gpus: Option<bool>,
    pub max_concurrent_jobs: Option<u32>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GlobalConfig {
    pub schema_version: u32,
    #[serde(default)]
    pub paths: GlobalPathConfig,
    #[serde(default)]
    pub host: HostConfig,
    #[serde(default)]
    pub telegram: TelegramConfig,
    #[serde(default, skip_serializing_if = "AgentCleanupConfig::is_default")]
    pub agent_cleanup: AgentCleanupConfig,
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            schema_version: GLOBAL_CONFIG_VERSION,
            paths: GlobalPathConfig::default(),
            host: HostConfig::default(),
            telegram: TelegramConfig::default(),
            agent_cleanup: AgentCleanupConfig::default(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct RuntimePaths {
    pub config_file: PathBuf,
    pub state_dir: PathBuf,
    pub runtime_dir: PathBuf,
    pub database: PathBuf,
    pub log_dir: PathBuf,
    pub worktree_dir: PathBuf,
    pub report_dir: PathBuf,
    pub worker_socket: PathBuf,
    pub supervisor_socket: PathBuf,
    pub resource_dir: PathBuf,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct LoadedProjectConfig {
    pub config_file: PathBuf,
    pub project_root: PathBuf,
    pub config: ProjectConfig,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct EffectiveConfig {
    pub paths: RuntimePaths,
    pub global: GlobalConfig,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<LoadedProjectConfig>,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("environment variable {variable} {reason}")]
    Environment {
        variable: &'static str,
        reason: String,
    },
    #[error("cannot read configuration file {path}: {source}")]
    Read {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid configuration file {path} at {field}: {reason}")]
    Invalid {
        path: PathBuf,
        field: String,
        reason: String,
    },
    #[error(
        "unsupported configuration version in {path} at schema_version: found {found}, supported version is {supported}; migrate the file or use a compatible Igor version"
    )]
    UnsupportedVersion {
        path: PathBuf,
        found: u32,
        supported: u32,
    },
    #[error(
        "project configuration was not found from {start}; run `igor init` or select a project explicitly"
    )]
    ProjectNotFound { start: PathBuf },
    #[error("refusing to overwrite existing file {path}; pass --force to replace it")]
    AlreadyExists { path: PathBuf },
    #[error("cannot write {path}: {source}")]
    Write {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
}

pub fn load_effective_config(
    environment: &Environment,
    overrides: &ConfigOverrides,
    cwd: &Path,
) -> Result<EffectiveConfig, ConfigError> {
    let config_file = normalize_absolute(&select_global_config_path(environment, overrides), cwd);
    let explicitly_selected =
        overrides.global_config.is_some() || environment.path("IGOR_CONFIG").is_some();
    let global = if config_file.is_file() {
        load_global_config(&config_file)?
    } else if explicitly_selected {
        return Err(read_missing(config_file));
    } else {
        GlobalConfig::default()
    };
    let paths = resolve_runtime_paths(environment, overrides, &config_file, &global, cwd);
    let project_file = match overrides
        .project
        .clone()
        .or_else(|| environment.path("IGOR_PROJECT"))
    {
        Some(path) => Some(explicit_project_file(cwd, &path)),
        None => discover_project_config(cwd),
    };
    let project = project_file
        .map(|path| load_project_config(&path))
        .transpose()?;
    Ok(EffectiveConfig {
        paths,
        global,
        project,
    })
}

#[must_use]
pub fn select_global_config_path(
    environment: &Environment,
    overrides: &ConfigOverrides,
) -> PathBuf {
    overrides
        .global_config
        .clone()
        .or_else(|| environment.path("IGOR_CONFIG"))
        .unwrap_or_else(|| {
            environment
                .xdg_path("XDG_CONFIG_HOME", environment.home.join(".config"))
                .join("igor/config.toml")
        })
}

#[must_use]
pub fn discover_project_config(start: &Path) -> Option<PathBuf> {
    start
        .ancestors()
        .map(|directory| directory.join(PROJECT_CONFIG_RELATIVE_PATH))
        .find(|candidate| candidate.is_file())
}

pub fn load_global_config(path: &Path) -> Result<GlobalConfig, ConfigError> {
    let input = read_config(path)?;
    parse_global_config(path, &input)
}

fn parse_global_config(path: &Path, input: &str) -> Result<GlobalConfig, ConfigError> {
    check_version(path, input, GLOBAL_CONFIG_VERSION)?;
    let mut config: GlobalConfig = parse_toml(path, input)?;
    config
        .agent_cleanup
        .normalize()
        .map_err(|reason| invalid_field(path, "agent_cleanup", reason))?;
    if config.host.cpu_threads == Some(0) {
        return Err(invalid_field(path, "host.cpu_threads", "must be positive"));
    }
    if config
        .host
        .memory_bytes
        .is_some_and(|value| !(1..=i64::MAX as u64).contains(&value))
    {
        return Err(invalid_field(
            path,
            "host.memory_bytes",
            &format!("must be between 1 and {}", i64::MAX),
        ));
    }
    validate_unique_names(path, "host.gpus", &config.host.gpus, "identities")?;
    if !(1..=MAX_CONCURRENT_JOBS).contains(&config.host.max_concurrent_jobs) {
        return Err(invalid_field(
            path,
            "host.max_concurrent_jobs",
            &format!("must be between 1 and {MAX_CONCURRENT_JOBS}"),
        ));
    }
    validate_unique_names(
        path,
        "host.named_resources",
        &config.host.named_resources,
        "names",
    )?;
    Ok(config)
}

/// Bounded/nonblocking supervisor authority read. Missing config disables peers;
/// secret-bearing cleanup config must be private. Call from a blocking task.
pub fn load_agent_cleanup_config(path: &Path) -> Result<AgentCleanupConfig, ConfigError> {
    let read_error = |source| ConfigError::Read {
        path: path.into(),
        source,
    };
    let mut file = match fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(AgentCleanupConfig::default());
        }
        Err(error) => return Err(read_error(error)),
    };
    let before = file.metadata().map_err(read_error)?;
    let owner = fs::metadata("/proc/self").map_err(read_error)?.uid();
    if !before.is_file() || before.uid() != owner || before.len() > 1024 * 1024 {
        return Err(invalid_field(
            path,
            "agent_cleanup",
            "expected an owned regular bounded config file",
        ));
    }
    let mut input = String::new();
    (&mut file)
        .take(1024 * 1024 + 1)
        .read_to_string(&mut input)
        .map_err(read_error)?;
    if input.len() > 1024 * 1024 {
        return Err(invalid_field(
            path,
            "agent_cleanup",
            "configuration is oversized",
        ));
    }
    let config = parse_global_config(path, &input)?;
    if config
        .agent_cleanup
        .opencode
        .iter()
        .any(|peer| peer.password.is_some())
        && before.mode() & 0o077 != 0
    {
        return Err(invalid_field(
            path,
            "agent_cleanup",
            "credential configuration must have private permissions",
        ));
    }
    let after = file.metadata().map_err(read_error)?;
    let named = fs::symlink_metadata(path).map_err(read_error)?;
    let stamp = |m: &fs::Metadata| {
        (
            m.dev(),
            m.ino(),
            m.len(),
            m.mode(),
            m.uid(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
    };
    if !named.is_file() || stamp(&before) != stamp(&after) || stamp(&after) != stamp(&named) {
        return Err(invalid_field(
            path,
            "agent_cleanup",
            "configuration changed while loading",
        ));
    }
    Ok(config.agent_cleanup)
}

fn validate_telegram_credentials(path: &Path, token: &str, chat: &str) -> Result<(), ConfigError> {
    if !valid_telegram_token(token) {
        return Err(invalid_field(
            path,
            "telegram.bot_token",
            "must be a valid bot token",
        ));
    }
    if !valid_telegram_chat(chat) {
        return Err(invalid_field(
            path,
            "telegram.chat_id",
            "must be a numeric chat ID",
        ));
    }
    Ok(())
}

fn valid_telegram_token(token: &str) -> bool {
    token.len() <= 256
        && token.split_once(':').is_some_and(|(prefix, suffix)| {
            !prefix.is_empty()
                && prefix.bytes().all(|byte| byte.is_ascii_digit())
                && suffix.len() >= 20
                && suffix
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
        })
}

fn valid_telegram_chat(chat: &str) -> bool {
    chat.parse::<i64>().is_ok_and(|id| id != 0)
}

pub fn update_global_telegram_config(
    path: &Path,
    token: &str,
    chat: &str,
) -> Result<(), ConfigError> {
    validate_telegram_credentials(path, token, chat)?;
    let input = if path.is_file() {
        read_config(path)?
    } else {
        format!("schema_version = {GLOBAL_CONFIG_VERSION}\n")
    };
    check_version(path, &input, GLOBAL_CONFIG_VERSION)?;
    let mut document: toml::Table = parse_toml(path, &input)?;
    let telegram = document
        .entry("telegram")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .ok_or_else(|| invalid_field(path, "telegram", "must be a table"))?;
    telegram.insert("bot_token".into(), toml::Value::String(token.into()));
    telegram.insert("chat_id".into(), toml::Value::String(chat.into()));
    let output = toml::to_string_pretty(&document).map_err(|source| ConfigError::Write {
        path: path.to_path_buf(),
        source: std::io::Error::other(source),
    })?;
    parse_global_config(path, &output)?;
    write_atomic(path, &output)
}

fn validate_unique_names(
    path: &Path,
    field: &str,
    values: &[String],
    description: &str,
) -> Result<(), ConfigError> {
    if values.iter().any(|value| value.trim().is_empty()) {
        return Err(invalid_field(
            path,
            field,
            &format!("{description} must not be empty"),
        ));
    }
    let unique: BTreeSet<_> = values.iter().collect();
    if unique.len() != values.len() {
        return Err(invalid_field(
            path,
            field,
            &format!("{description} must be unique"),
        ));
    }
    Ok(())
}

pub fn update_global_host_config(
    path: &Path,
    update: &HostConfigUpdate,
) -> Result<GlobalConfig, ConfigError> {
    let input = if path.is_file() {
        read_config(path)?
    } else {
        format!("schema_version = {GLOBAL_CONFIG_VERSION}\n")
    };
    check_version(path, &input, GLOBAL_CONFIG_VERSION)?;
    // Edit the raw document so serializing SecretString never replaces credentials with REDACTED.
    let mut document: toml::Table = parse_toml(path, &input)?;
    let host = document
        .entry("host")
        .or_insert_with(|| toml::Value::Table(toml::Table::new()))
        .as_table_mut()
        .ok_or_else(|| invalid_field(path, "host", "must be a table"))?;
    update_optional_integer(
        path,
        host,
        "cpu_threads",
        update.cpu_threads.map(|value| value.map(u64::from)),
    )?;
    update_optional_integer(path, host, "memory_bytes", update.memory_bytes)?;
    if let Some(gpus) = &update.gpus {
        host.insert(
            "gpus".into(),
            toml::Value::Array(gpus.iter().cloned().map(toml::Value::String).collect()),
        );
    }
    if let Some(discover_gpus) = update.discover_gpus {
        host.insert("discover_gpus".into(), toml::Value::Boolean(discover_gpus));
    }
    if let Some(max_concurrent_jobs) = update.max_concurrent_jobs {
        host.insert(
            "max_concurrent_jobs".into(),
            toml::Value::Integer(i64::from(max_concurrent_jobs)),
        );
    }
    let output = toml::to_string_pretty(&document).map_err(|source| ConfigError::Write {
        path: path.to_path_buf(),
        source: std::io::Error::other(source),
    })?;
    let config = parse_global_config(path, &output)?;
    write_atomic(path, &output)?;
    Ok(config)
}

fn update_optional_integer(
    path: &Path,
    table: &mut toml::Table,
    key: &str,
    update: Option<Option<u64>>,
) -> Result<(), ConfigError> {
    match update {
        Some(Some(value)) => {
            let value = i64::try_from(value)
                .map_err(|_| invalid_field(path, &format!("host.{key}"), "is too large"))?;
            table.insert(key.into(), toml::Value::Integer(value));
        }
        Some(None) => {
            table.remove(key);
        }
        None => {}
    }
    Ok(())
}

pub fn load_project_config(path: &Path) -> Result<LoadedProjectConfig, ConfigError> {
    let input = read_config(path)?;
    check_version(path, &input, PROJECT_CONFIG_VERSION)?;
    let mut config: ProjectConfig = parse_toml(path, &input)?;
    let project_root = path
        .parent()
        .and_then(Path::parent)
        .unwrap_or_else(|| Path::new("."));
    let project_root = normalize_absolute(project_root, Path::new("."));
    config.paths.artifact_root = resolve_project_path(
        path,
        "paths.artifact_root",
        &project_root,
        &config.paths.artifact_root,
    )?;
    for (index, cleanup_root) in config.paths.cleanup_roots.iter_mut().enumerate() {
        *cleanup_root = resolve_project_path(
            path,
            &format!("paths.cleanup_roots[{index}]"),
            &project_root,
            cleanup_root,
        )?;
    }
    config.report.output =
        resolve_project_path(path, "report.output", &project_root, &config.report.output)?;
    config.report.prompt_file = resolve_project_path(
        path,
        "report.prompt_file",
        &project_root,
        &config.report.prompt_file,
    )?;
    for (index, declared_path) in config
        .provenance
        .scientific_configurations
        .iter_mut()
        .enumerate()
    {
        *declared_path = resolve_project_path(
            path,
            &format!("provenance.scientific_configurations[{index}]"),
            &project_root,
            declared_path,
        )?;
    }
    for (index, declared_path) in config.provenance.immutable_inputs.iter_mut().enumerate() {
        *declared_path = resolve_project_path(
            path,
            &format!("provenance.immutable_inputs[{index}]"),
            &project_root,
            declared_path,
        )?;
    }
    Ok(LoadedProjectConfig {
        config_file: path.to_path_buf(),
        project_root,
        config,
    })
}

pub fn initialize_project(root: &Path, force: bool) -> Result<Vec<PathBuf>, ConfigError> {
    let config_path = root.join(PROJECT_CONFIG_RELATIVE_PATH);
    let prompt_path = root.join(REPORT_PROMPT_RELATIVE_PATH);
    let config_directory = config_path.parent().unwrap_or(root);
    match fs::symlink_metadata(config_directory) {
        Ok(metadata) if !metadata.is_dir() || metadata.file_type().is_symlink() => {
            return Err(ConfigError::Write {
                path: config_directory.to_path_buf(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "project config directory must be a directory, not a symlink",
                ),
            });
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(ConfigError::Write {
                path: config_directory.to_path_buf(),
                source,
            });
        }
    }
    for path in [&config_path, &prompt_path] {
        match fs::symlink_metadata(path) {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_file() => {
                return Err(ConfigError::Write {
                    path: path.to_path_buf(),
                    source: std::io::Error::new(
                        std::io::ErrorKind::InvalidInput,
                        "target must be a regular file, not a symlink",
                    ),
                });
            }
            Ok(_) if !force => {
                return Err(ConfigError::AlreadyExists {
                    path: path.to_path_buf(),
                });
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(ConfigError::Write {
                    path: path.to_path_buf(),
                    source,
                });
            }
        }
    }
    fs::create_dir_all(config_directory).map_err(|source| ConfigError::Write {
        path: config_directory.to_path_buf(),
        source,
    })?;
    let write = if force {
        write_project_file_atomic
    } else {
        write_file
    };
    write(
        &config_path,
        include_str!("../../../config/example-project.toml"),
    )?;
    write(&prompt_path, DEFAULT_REPORT_PROMPT)?;
    Ok(vec![config_path, prompt_path])
}

fn write_project_file_atomic(path: &Path, contents: &str) -> Result<(), ConfigError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let previous_permissions = match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {
            Some(metadata.permissions())
        }
        Ok(_) => {
            return Err(ConfigError::Write {
                path: path.to_path_buf(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "target must be a regular file, not a symlink",
                ),
            });
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(source) => {
            return Err(ConfigError::Write {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let temporary = parent.join(format!(".igor-init-{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o666)
            .open(&temporary)?;
        if let Some(permissions) = previous_permissions {
            file.set_permissions(permissions)?;
        }
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        Ok::<_, std::io::Error>(())
    })();
    if let Err(source) = result {
        let _ = fs::remove_file(&temporary);
        return Err(ConfigError::Write {
            path: path.to_path_buf(),
            source,
        });
    }
    Ok(())
}

fn resolve_runtime_paths(
    environment: &Environment,
    overrides: &ConfigOverrides,
    config_file: &Path,
    global: &GlobalConfig,
    cwd: &Path,
) -> RuntimePaths {
    let state_base = environment.xdg_path("XDG_STATE_HOME", environment.home.join(".local/state"));
    let runtime_base = environment.xdg_path(
        "XDG_RUNTIME_DIR",
        PathBuf::from(format!("/run/user/{}", environment.uid)),
    );
    let config_parent = config_file.parent().unwrap_or_else(|| Path::new("."));
    let configured = |value: &Option<PathBuf>| {
        value
            .as_ref()
            .map(|path| normalize_absolute(path, config_parent))
    };
    let choose = |explicit: &Option<PathBuf>, variable, config: &Option<PathBuf>, fallback| {
        explicit
            .as_ref()
            .map(|path| normalize_absolute(path, cwd))
            .or_else(|| {
                environment
                    .path(variable)
                    .map(|path| normalize_absolute(&path, cwd))
            })
            .or_else(|| configured(config))
            .unwrap_or(fallback)
    };
    let state_dir = choose(
        &overrides.state_dir,
        "IGOR_STATE_DIR",
        &global.paths.state_dir,
        state_base.join("igor"),
    );
    let runtime_dir = choose(
        &overrides.runtime_dir,
        "IGOR_RUNTIME_DIR",
        &global.paths.runtime_dir,
        runtime_base.join("igor"),
    );
    let database = choose(
        &overrides.database,
        "IGOR_DATABASE",
        &global.paths.database,
        state_dir.join("igor.sqlite3"),
    );
    let log_dir = choose(
        &overrides.log_dir,
        "IGOR_LOG_DIR",
        &global.paths.log_dir,
        state_dir.join("logs"),
    );
    let worktree_dir = choose(
        &overrides.worktree_dir,
        "IGOR_WORKTREE_DIR",
        &global.paths.worktree_dir,
        state_dir.join("worktrees"),
    );
    let report_dir = choose(
        &overrides.report_dir,
        "IGOR_REPORT_DIR",
        &global.paths.report_dir,
        state_dir.join("reports"),
    );
    RuntimePaths {
        config_file: config_file.to_path_buf(),
        state_dir,
        runtime_dir: runtime_dir.clone(),
        database,
        log_dir,
        worktree_dir,
        report_dir,
        worker_socket: runtime_dir.join("worker.sock"),
        supervisor_socket: runtime_dir.join("supervisor.sock"),
        resource_dir: runtime_dir.join("resources"),
    }
}

fn explicit_project_file(cwd: &Path, selected: &Path) -> PathBuf {
    let selected = normalize_absolute(selected, cwd);
    if selected
        .extension()
        .is_some_and(|extension| extension == "toml")
    {
        selected
    } else {
        selected.join(PROJECT_CONFIG_RELATIVE_PATH)
    }
}

fn resolve_project_path(
    config_file: &Path,
    field: &str,
    project_root: &Path,
    value: &Path,
) -> Result<PathBuf, ConfigError> {
    let resolved = normalize_absolute(value, project_root);
    if !resolved.starts_with(project_root) {
        return Err(ConfigError::Invalid {
            path: config_file.to_path_buf(),
            field: field.into(),
            reason: format!(
                "path {} escapes project root {}",
                value.display(),
                project_root.display()
            ),
        });
    }
    Ok(resolved)
}

fn normalize_absolute(path: &Path, base: &Path) -> PathBuf {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    };
    let mut normalized = PathBuf::new();
    for component in joined.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

#[derive(Deserialize)]
struct Version {
    schema_version: u32,
}

fn check_version(path: &Path, input: &str, supported: u32) -> Result<(), ConfigError> {
    let version: Version = parse_toml(path, input)?;
    if version.schema_version != supported {
        return Err(ConfigError::UnsupportedVersion {
            path: path.to_path_buf(),
            found: version.schema_version,
            supported,
        });
    }
    Ok(())
}

fn parse_toml<T: DeserializeOwned>(path: &Path, input: &str) -> Result<T, ConfigError> {
    let deserializer = toml::Deserializer::parse(input)
        .map_err(|error| invalid_toml(path, input, "document".into(), &error))?;
    serde_path_to_error::deserialize(deserializer).map_err(|error| {
        let field = if error.path().to_string().is_empty() {
            "document".into()
        } else {
            error.path().to_string()
        };
        invalid_toml(path, input, field, error.inner())
    })
}

fn invalid_toml(path: &Path, input: &str, field: String, error: &toml::de::Error) -> ConfigError {
    let location = error
        .span()
        .map(|span| line_column(input, span.start))
        .map_or_else(String::new, |(line, column)| {
            format!(" at line {line}, column {column}")
        });
    ConfigError::Invalid {
        path: path.to_path_buf(),
        field,
        reason: format!("{}{location}", error.message()),
    }
}

fn invalid_field(path: &Path, field: &str, reason: &str) -> ConfigError {
    ConfigError::Invalid {
        path: path.to_path_buf(),
        field: field.into(),
        reason: reason.into(),
    }
}

fn line_column(input: &str, offset: usize) -> (usize, usize) {
    let prefix = &input[..offset.min(input.len())];
    let line = prefix.bytes().filter(|byte| *byte == b'\n').count() + 1;
    let column = prefix
        .rsplit_once('\n')
        .map_or(prefix.len(), |(_, tail)| tail.len())
        + 1;
    (line, column)
}

fn read_config(path: &Path) -> Result<String, ConfigError> {
    fs::read_to_string(path).map_err(|source| ConfigError::Read {
        path: path.to_path_buf(),
        source,
    })
}

fn read_missing(path: PathBuf) -> ConfigError {
    ConfigError::Read {
        path,
        source: std::io::Error::from(std::io::ErrorKind::NotFound),
    }
}

fn write_file(path: &Path, contents: &str) -> Result<(), ConfigError> {
    fs::write(path, contents).map_err(|source| ConfigError::Write {
        path: path.to_path_buf(),
        source,
    })
}

fn write_atomic(path: &Path, contents: &str) -> Result<(), ConfigError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|source| ConfigError::Write {
        path: parent.to_path_buf(),
        source,
    })?;
    let temporary = parent.join(format!(".igor-config-{}.tmp", uuid::Uuid::new_v4()));
    let result = (|| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(contents.as_bytes())?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        Ok::<_, std::io::Error>(())
    })();
    if let Err(source) = result {
        let _ = fs::remove_file(&temporary);
        return Err(ConfigError::Write {
            path: path.to_path_buf(),
            source,
        });
    }
    Ok(())
}

const DEFAULT_REPORT_PROMPT: &str = "# Igor report prompt\n\nGenerate a concise scientific report. Do not mix superseded generations.\n";
