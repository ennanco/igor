//! Worker and supervisor runtime and local protocol for Igor.

mod agent_session_journal;
mod agent_session_recovery;
mod extract;
mod opencode;
mod opencode_cli;
mod opencode_lifecycle;
mod pi;
mod protocol;
mod report_agents;
mod report_triggers;
mod reports;
mod runtime;
mod supervisor;
mod systemd;
mod telegram;
mod worker;

pub use agent_session_journal::PersistentAgentSessionRecorder;
pub use agent_session_recovery::recover_agent_session;
pub use opencode::{MAX_OPENCODE_RESPONSE_BYTES, OpenCodeApiAdapter, OpenCodeApiConfig};
pub use opencode_cli::{MAX_OPENCODE_CLI_STDOUT_BYTES, OpenCodeCliAdapter, OpenCodeCliConfig};
pub use opencode_lifecycle::{OpenCodeCleanup, OpenCodeInvocation, OpenCodeInvocationTask};
pub use pi::{MAX_PI_STDERR_BYTES, MAX_PI_STDOUT_BYTES, PiPrintAdapter, PiPrintConfig};
pub use protocol::{
    AgentCleanupStatus, DaemonRole, DatabaseStatus, Health, PROTOCOL_VERSION, ProtocolError,
    ProtocolErrorKind, Request, RequestEnvelope, Response, ResponseEnvelope, Version,
};
pub use runtime::{Client, ClientError, DaemonError, run, run_until};
pub use telegram::{SendResult, TelegramClient, format_notification};
