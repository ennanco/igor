use std::{fmt, future::Future, path::Path, path::PathBuf, pin::Pin};

use thiserror::Error;

use crate::{
    ActionId, AgentReportBinding, AgentSessionEffect, AgentSessionReceipt, AgentSessionScope,
    ReportId,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentBackend {
    Pi,
    Opencode,
}

/// Model-service identity, distinct from the executable/backend used to call it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgentModel {
    provider: String,
    model: String,
}

impl AgentModel {
    pub fn new(provider: String, model: String) -> Result<Self, AgentError> {
        for (field, value) in [("provider", &provider), ("model", &model)] {
            if value.trim().is_empty() || value.chars().any(char::is_control) {
                return Err(AgentError::InvalidRequest { field });
            }
        }
        Ok(Self { provider, model })
    }

    #[must_use]
    pub fn provider(&self) -> &str {
        &self.provider
    }

    #[must_use]
    pub fn model(&self) -> &str {
        &self.model
    }
}

/// In-memory input, not a persisted spec. The caller supplies a checked private
/// context directory; construction performs no filesystem I/O or isolation.
#[derive(Clone, Eq, PartialEq)]
pub struct AgentRequest {
    action_id: ActionId,
    report_run_id: ReportId,
    context_directory: PathBuf,
    prompt: String,
    model: Option<AgentModel>,
    report_input: Option<Vec<u8>>,
    report_binding: Option<AgentReportBinding>,
}

impl AgentRequest {
    pub fn new(
        action_id: ActionId,
        report_run_id: ReportId,
        context_directory: PathBuf,
        prompt: String,
        model: Option<AgentModel>,
    ) -> Result<Self, AgentError> {
        if !context_directory.is_absolute() {
            return Err(AgentError::InvalidRequest {
                field: "context_directory",
            });
        }
        if prompt.trim().is_empty() || prompt.contains('\0') {
            return Err(AgentError::InvalidRequest { field: "prompt" });
        }
        Ok(Self {
            action_id,
            report_run_id,
            context_directory,
            prompt,
            model,
            report_input: None,
            report_binding: None,
        })
    }

    #[must_use]
    pub fn action_id(&self) -> ActionId {
        self.action_id
    }

    #[must_use]
    pub fn report_run_id(&self) -> ReportId {
        self.report_run_id
    }

    #[must_use]
    pub fn context_directory(&self) -> &Path {
        &self.context_directory
    }

    #[must_use]
    pub fn prompt(&self) -> &str {
        &self.prompt
    }

    #[must_use]
    pub fn model(&self) -> Option<&AgentModel> {
        self.model.as_ref()
    }

    /// Frozen JSON input produced only by verified report-context staging.
    /// Low-level requests have no report payload and cannot invoke report adapters.
    #[must_use]
    pub fn serialized_report_input(&self) -> Option<&[u8]> {
        self.report_input.as_deref()
    }

    #[must_use]
    pub fn report_binding(&self) -> Option<&AgentReportBinding> {
        self.report_binding.as_ref()
    }

    pub(crate) fn with_report_input(mut self, input: Vec<u8>, binding: AgentReportBinding) -> Self {
        self.report_input = Some(input);
        self.report_binding = Some(binding);
        self
    }

    /// Stable discovery identity for an external session whose ID is not known yet.
    #[must_use]
    pub fn session_title(&self) -> String {
        format!("igor:generate_report:{}", self.report_run_id)
    }
}

impl fmt::Debug for AgentRequest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AgentRequest")
            .field("action_id", &self.action_id)
            .field("report_run_id", &self.report_run_id)
            .field("context_directory", &self.context_directory)
            .field("prompt_bytes", &self.prompt.len())
            .field("model", &self.model)
            .field(
                "report_input_bytes",
                &self.report_input.as_ref().map(Vec::len),
            )
            .finish()
    }
}

/// A cleanup handle, retained independently of the generation future/result.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AgentSession {
    backend: AgentBackend,
    action_id: ActionId,
    report_run_id: ReportId,
    external_id: String,
}

impl AgentSession {
    pub fn new(
        backend: AgentBackend,
        action_id: ActionId,
        report_run_id: ReportId,
        external_id: String,
    ) -> Result<Self, AgentError> {
        // Pi's print/no-session contract must never invent a saved session.
        if backend == AgentBackend::Pi
            || external_id.trim().is_empty()
            || external_id.chars().any(char::is_control)
        {
            return Err(AgentError::InvalidSession);
        }
        Ok(Self {
            backend,
            action_id,
            report_run_id,
            external_id,
        })
    }

    pub fn validate_for(
        &self,
        backend: AgentBackend,
        request: &AgentRequest,
    ) -> Result<(), AgentError> {
        if self.backend != backend
            || self.action_id != request.action_id
            || self.report_run_id != request.report_run_id
        {
            return Err(AgentError::SessionMismatch);
        }
        Ok(())
    }

    #[must_use]
    pub fn backend(&self) -> AgentBackend {
        self.backend
    }

    #[must_use]
    pub fn action_id(&self) -> ActionId {
        self.action_id
    }

    #[must_use]
    pub fn report_run_id(&self) -> ReportId {
        self.report_run_id
    }

    /// Opaque identifier: adapters must encode it for their API or pass it as a
    /// literal argv item, never interpolate it into a shell command or path.
    #[must_use]
    pub fn external_id(&self) -> &str {
        &self.external_id
    }
}

/// Parsed agent output. Markdown still needs application-level validation before
/// publication. An unreported provider/model/version remains unknown.
#[derive(Clone, Eq, PartialEq)]
pub struct AgentOutput {
    pub markdown: String,
    pub model: Option<AgentModel>,
    pub agent_version: Option<String>,
}

impl fmt::Debug for AgentOutput {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AgentOutput")
            .field("markdown_bytes", &self.markdown.len())
            .field("model", &self.model)
            .field("agent_version", &self.agent_version)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AgentProcessExit {
    Code(i32),
    Signal(i32),
}

#[derive(Debug, Error)]
pub enum AgentError {
    #[error("invalid agent request field: {field}")]
    InvalidRequest { field: &'static str },
    #[error("invalid agent session handle")]
    InvalidSession,
    #[error("agent session does not belong to this backend/action/run")]
    SessionMismatch,
    #[error("cannot start agent process: {0}")]
    Spawn(#[source] std::io::Error),
    #[error("agent process failed: {status:?}")]
    ProcessFailed { status: AgentProcessExit },
    #[error("agent transport unavailable")]
    Transport,
    #[error("agent API request failed with HTTP {status}")]
    Http { status: u16 },
    #[error("invalid agent response: {reason}")]
    Protocol { reason: &'static str },
    #[error("agent session could not be recorded")]
    SessionRecording,
    #[error("agent invocation cancelled")]
    Cancelled,
    #[error("agent invocation timed out")]
    TimedOut,
    #[error("agent output exceeded its capture limit")]
    OutputLimitExceeded,
}

pub type AgentFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, AgentError>> + Send + 'a>>;

/// Caller-owned session sink, outliving generation even on failure/cancellation.
/// Implementations must validate ownership and durably record the handle before
/// acknowledging it. Repeated observation of the same handle must be idempotent.
pub trait AgentSessionRecorder: Send + Sync {
    fn record<'a>(&'a self, session: &'a AgentSession) -> AgentFuture<'a, ()>;

    /// Process-local recorders may use defaults. Durable recorders must fence
    /// each effect with a committed intent/claim, without holding a writer over I/O.
    fn authorize<'a>(
        &'a self,
        _session: &'a AgentSession,
        _scope: &'a AgentSessionScope,
        _effect: AgentSessionEffect,
    ) -> AgentFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn heartbeat_interval(&self) -> Option<std::time::Duration> {
        None
    }
    fn heartbeat<'a>(
        &'a self,
        _session: &'a AgentSession,
        _scope: &'a AgentSessionScope,
    ) -> AgentFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
    fn finish<'a>(
        &'a self,
        _session: &'a AgentSession,
        _scope: &'a AgentSessionScope,
        receipt: AgentSessionReceipt,
    ) -> AgentFuture<'a, AgentSessionReceipt> {
        Box::pin(async move { Ok(receipt) })
    }
}

/// Asynchronous external-agent boundary; implementations live outside core.
///
/// Before calling generate, the caller must persist a cleanup intent for the
/// stable session title (OpenCode), along with the frozen request identity.
/// Adapters record every observed session ID through the sink immediately: API
/// adapters await recording before prompting; CLI adapters do so at the first
/// structured ID event. Recording failure stops further generation work.
///
/// Caller owns leases, cancellation/deadlines, durable evidence and publication.
/// Dropping generate must release local processes/resources; it cannot guarantee
/// remote cancellation or deletion. The independent cleanup path must run on
/// success, failure and recovered interruption. No database or final report path
/// is part of the request; this is an integration boundary, not an OS sandbox.
pub trait CodingAgentAdapter: Send + Sync {
    fn backend(&self) -> AgentBackend;

    fn generate<'a>(
        &'a self,
        request: &'a AgentRequest,
        sessions: &'a dyn AgentSessionRecorder,
    ) -> AgentFuture<'a, AgentOutput>;

    /// Idempotent for an already absent session; must reject a different backend.
    /// Usable without the prompt/context directory or a successful generation.
    fn cleanup_session<'a>(&'a self, session: &'a AgentSession) -> AgentFuture<'a, ()>;
}
