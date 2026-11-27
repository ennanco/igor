use crate::{
    ActionId, AgentBackend, AgentError, AgentRequest, AgentSession, FamilyId, GenerationId,
    ProjectId, ReportId,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Component, PathBuf};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentReportBinding {
    pub project_id: ProjectId,
    pub family_id: FamilyId,
    pub generation_id: GenerationId,
    pub source_context_sha256: String,
    pub prompt_sha256: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSessionModel {
    pub provider: String,
    pub model: String,
}

/// Non-secret frozen peer/resource identity. Authentication is deliberately not
/// serializable here; unknown fields are rejected on rehydration.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSessionScope {
    pub schema_version: u32,
    pub action_id: ActionId,
    pub report_run_id: ReportId,
    pub binding: AgentReportBinding,
    pub endpoint: String,
    pub directory: PathBuf,
    pub agent: String,
    pub input_sha256: String,
    pub model: Option<AgentSessionModel>,
}

impl std::fmt::Debug for AgentSessionScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentSessionScope")
            .field("schema_version", &self.schema_version)
            .field("action_id", &self.action_id)
            .field("report_run_id", &self.report_run_id)
            .field("binding", &self.binding)
            .field("endpoint", &"<configured>")
            .field("directory", &self.directory)
            .field("agent", &self.agent)
            .field("input_sha256", &self.input_sha256)
            .field("model", &self.model)
            .finish()
    }
}

impl AgentSessionScope {
    pub fn validate(&self) -> Result<(), AgentError> {
        let invalid = || AgentError::InvalidRequest {
            field: "agent session scope",
        };
        if self.schema_version != 1 || self.endpoint.len() > 8192 {
            return Err(invalid());
        }
        let url = url::Url::parse(&self.endpoint).map_err(|_| invalid())?;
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
            || !url.path().ends_with('/')
            || url.as_str() != self.endpoint
            || !self.directory.is_absolute()
            || self.directory.to_str().is_none()
            || self.directory.as_os_str().len() > 4096
            || self
                .directory
                .as_os_str()
                .to_string_lossy()
                .chars()
                .any(char::is_control)
            || self
                .directory
                .components()
                .any(|part| !matches!(part, Component::RootDir | Component::Normal(_)))
            || self.agent.is_empty()
            || self.agent.len() > 128
            || matches!(self.agent.as_str(), "." | "..")
            || !self
                .agent
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
            || !valid_hash(&self.input_sha256)
            || !valid_hash(&self.binding.source_context_sha256)
            || !valid_hash(&self.binding.prompt_sha256)
            || self.model.as_ref().is_some_and(|model| {
                [&model.provider, &model.model].iter().any(|value| {
                    value.trim().is_empty()
                        || value.len() > 256
                        || value.chars().any(char::is_control)
                })
            })
        {
            return Err(invalid());
        }
        Ok(())
    }
    pub fn validate_request(&self, request: &AgentRequest) -> Result<(), AgentError> {
        self.validate()?;
        let input = request
            .serialized_report_input()
            .ok_or(AgentError::InvalidRequest {
                field: "verified report input",
            })?;
        let model = request.model().map(|model| AgentSessionModel {
            provider: model.provider().into(),
            model: model.model().into(),
        });
        if self.action_id != request.action_id()
            || self.report_run_id != request.report_run_id()
            || request.report_binding() != Some(&self.binding)
            || model != self.model
            || self.input_sha256 != format!("sha256:{:x}", Sha256::digest(input))
        {
            return Err(AgentError::SessionMismatch);
        }
        Ok(())
    }
    pub fn session(&self) -> Result<AgentSession, AgentError> {
        AgentSession::new(
            AgentBackend::Opencode,
            self.action_id,
            self.report_run_id,
            format!(
                "ses_igor_{}",
                self.report_run_id.to_string().replace('-', "")
            ),
        )
    }
    #[must_use]
    pub fn title(&self) -> String {
        format!("igor:generate_report:{}", self.report_run_id)
    }
}

fn valid_hash(value: &str) -> bool {
    value
        .strip_prefix("sha256:")
        .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|c| c.is_ascii_hexdigit()))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AgentSessionEffect {
    ReadOutput,
    Create,
    Prompt,
    Cleanup,
    Delete,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentSessionFailure {
    Transport,
    Http { status: u16 },
    Timeout,
    Scope,
    Protocol,
    Lease,
    CreationUnconfirmed,
}
impl AgentSessionFailure {
    #[must_use]
    pub fn from_error(error: &AgentError) -> Self {
        match error {
            AgentError::Http { status } => Self::Http { status: *status },
            AgentError::TimedOut => Self::Timeout,
            AgentError::SessionMismatch | AgentError::InvalidSession => Self::Scope,
            AgentError::SessionRecording => Self::Lease,
            AgentError::Protocol { .. } | AgentError::OutputLimitExceeded => Self::Protocol,
            _ => Self::Transport,
        }
    }
    #[must_use]
    pub fn error(&self) -> AgentError {
        match self {
            Self::Http { status } => AgentError::Http { status: *status },
            Self::Timeout => AgentError::TimedOut,
            Self::Scope => AgentError::SessionMismatch,
            Self::Lease => AgentError::SessionRecording,
            Self::Transport => AgentError::Transport,
            Self::Protocol => AgentError::Protocol {
                reason: "agent session cleanup pending",
            },
            Self::CreationUnconfirmed => AgentError::Protocol {
                reason: "agent session creation requires reconciliation",
            },
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum AgentSessionDisposition {
    NotRequired,
    Removed,
    Pending { error: AgentSessionFailure },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentSessionReceipt {
    pub disposition: AgentSessionDisposition,
    /// True only after a valid owned CREATE acknowledgement, never merely GET404.
    pub creation_confirmed: bool,
}
